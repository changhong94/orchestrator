package orch

import (
	"context"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	"reflect"
	"time"

	"github.com/google/uuid"

	conductorextension "github.com/kuasar-sandbox/orchestrator/app/conductor/extension"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/nodepath"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

func (o *Orchestrator) Create(ctx context.Context, req api.CreateReq) (*types.Sandbox, error) {
	if _, ok := req.Metadata[nativeForkParentKey]; ok {
		return nil, fmt.Errorf("%w: native fork lineage is host owned", api.ErrBadRequest)
	}
	if err := types.ValidateIdleTimeout(req.IdleTimeout); err != nil {
		return nil, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	if req.MaxCheckpoints != 0 && req.MaxCheckpoints != 1 {
		return nil, fmt.Errorf("%w: max_checkpoints must be 1", api.ErrBadRequest)
	}

	admissionStarted := time.Now()
	markCreate, finishCreate := admissionStageTiming("create_request", "")
	defer finishCreate()
	if req.TimeoutSec <= 0 {
		req.TimeoutSec = o.cfg.Sandbox.TimeoutSec
	}
	pair, err := o.resolveAllowed(ctx, req.APIKey)
	if err != nil {
		return nil, err
	}
	if pair.APISecret == "" {
		return nil, api.ErrNotAllowed
	}
	markCreate("authenticate")
	req, err = o.selectImageTemplateContext(ctx, req)
	if err != nil {
		return nil, err
	}
	markCreate("image_catalog")
	identity, metadata, err := sandboxcfg.ExtractIdentity(req.Metadata)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	// Identity is core-owned after extraction. The Hook receives the remaining
	// request configuration, not another writable identity carrier.
	req.Metadata = metadata
	tmpl, normalized, mmdsDoc, err := o.normalizeSandboxCreateDefinition(ctx, req.APIKey, req.TemplateID, req.Metadata, req.MMDSHeader)
	if err != nil {
		return nil, err
	}

	markCreate("normalize")
	poolSpec, err := sandboxcfg.ParseSpec(normalized.Metadata)
	if err != nil {
		return nil, err
	}
	poolNetworkCompatible := reflect.DeepEqual(poolSpec.Network, sandboxcfg.NetworkSpec{})
	restorePoolCompatible := preparedSnapshotCreateCompatible(o.cfg.Sandbox.PrivateRAMFork, tmpl, poolSpec)
	// A prepared VM already has its immutable runtime identity. Choose it before
	// fresh admission, then durably transfer the network lease before assignment.
	if poolNetworkCompatible && o.runnerPool != nil && identity.ID == "" && identity.StableID == "" && (tmpl.Kind == types.KindSbx || tmpl.Kind == types.KindImg || restorePoolCompatible) && tmpl.Profile == types.ProfileE2B && o.extensionSandboxHook == nil && len(req.Workspaces) == 0 {
		pools := o.runnerPool.PreparedPool(tmpl.Kind == types.KindSnp)
		if len(pools.pools) > 0 {
			var accepted *types.Sandbox
			var attempt *launchAttempt
			claimCtx, cancel := context.WithTimeout(ctx, o.cfg.Units.PoolWaitDuration())
			defer cancel()
			queueStarted := time.Now()
			_, _, err := pools.AssignNew(claimCtx, "", func(run string) (bool, func()) { return o.acquireRunSessionAssignmentFence(runKindSandbox, run) }, func(run string) (string, error) {
				poolStage(run, "create_wait_slot", queueStarted)
				var err error
				markCreate("lease_selection")
				commitStarted := time.Now()
				accepted, attempt, err = o.acceptSandboxCreate(claimCtx, sandboxCreateSpec{ID: run, PreparedRun: run, Template: tmpl, Pair: pair, Config: normalized, Env: req.EnvVars, TimeoutSeconds: req.TimeoutSec, IdleTimeout: types.CloneIdleTimeout(req.IdleTimeout), AutoPauseMemory: req.AutoPauseMemory, AutoReset: req.AutoReset, InitialMMDS: initialMMDSRouteSecretValues(mmdsDoc)})
				o.log.Info("prepared VM admission commit", "run_id", run, "duration", time.Since(commitStarted), "error", err)
				if err != nil {
					return "", err
				}
				return run, nil
			})
			if err != nil {
				return nil, err
			}
			o.logLaunchPhase(attempt, accepted, "admission_duration", time.Since(admissionStarted))
			return cloneSandbox(accepted), nil
		}
	}
	sid := identity.ID
	if sid == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return nil, fmt.Errorf("orch: new id: %w", err)
		}
		sid = id.String()
	}

	if o.extensionSandboxHook != nil {
		candidate, err := o.prepareSandboxCreateHook(ctx, conductorextension.SandboxOriginDirect, sid, &conductorextension.SandboxCreateRequest{
			TemplateID: tmpl.String(), Profile: conductorextension.Profile(tmpl.Profile), TimeoutSeconds: req.TimeoutSec,
			Metadata: cloneStringMap(req.Metadata), Env: cloneStringMap(req.EnvVars), Secure: req.Secure,
			IdleTimeout: types.CloneIdleTimeout(req.IdleTimeout), AutoPauseMemory: cloneBool(req.AutoPauseMemory), AutoReset: req.AutoReset, MMDS: cloneString(req.MMDSHeader),
		})
		if err != nil {
			return nil, err
		}
		if candidate.TimeoutSeconds <= 0 {
			candidate.TimeoutSeconds = o.cfg.Sandbox.TimeoutSec
		}
		if candidate.TimeoutSeconds <= 0 {
			return nil, fmt.Errorf("%w: sandbox timeout must be positive", api.ErrBadRequest)
		}
		finalTemplate, finalConfig, finalMMDS, err := o.normalizeSandboxCreateDefinition(ctx, req.APIKey, candidate.TemplateID, candidate.Metadata, candidate.MMDS)
		if err != nil {
			return nil, err
		}
		if finalTemplate.Profile != tmpl.Profile {
			return nil, fmt.Errorf("%w: extension changed core-owned sandbox profile", api.ErrBadRequest)
		}
		tmpl, normalized, mmdsDoc = finalTemplate, finalConfig, finalMMDS
		req.TimeoutSec, req.EnvVars, req.AutoPauseMemory = candidate.TimeoutSeconds, cloneStringMap(candidate.Env), cloneBool(candidate.AutoPauseMemory)
		req.AutoReset = candidate.AutoReset
		req.IdleTimeout = types.CloneIdleTimeout(candidate.IdleTimeout)
	}
	normalized.Workspaces = req.Workspaces
	accepted, attempt, err := o.acceptSandboxCreate(ctx, sandboxCreateSpec{
		ID: sid, StableID: identity.StableID, Template: tmpl, Pair: pair,
		Config: normalized, Env: req.EnvVars, TimeoutSeconds: req.TimeoutSec,
		IdleTimeout: types.CloneIdleTimeout(req.IdleTimeout), AutoPauseMemory: req.AutoPauseMemory, AutoReset: req.AutoReset, InitialMMDS: initialMMDSRouteSecretValues(mmdsDoc),
	})
	if err != nil {
		return nil, err
	}
	o.logLaunchPhase(attempt, accepted, "admission_duration", time.Since(admissionStarted))
	return cloneSandbox(accepted), nil
}

// A new snapshot instance already receives mandatory --fork-identity in
// sandboxFinalLaunchSpec, independently of caller metadata. Pool eligibility
// must use that same create semantic, rather than requiring an opt-in flag.
// This only selects an empty holder: authenticated artifact admission, exact
// resource/provider validation, owner transfer and the guest ACK still follow.
func preparedSnapshotCreateCompatible(privateRAM bool, tmpl types.TemplateID, spec sandboxcfg.SandboxSpec) bool {
	return privateRAM && tmpl.Kind == types.KindSnp && reflect.DeepEqual(spec.Resource, sandboxcfg.ResourcePatch{})
}

// normalizeSandboxCreateDefinition retains the direct API's template aliases
// and MMDS input boundary. Cluster commands keep their canonical template and
// trusted context, but share normalizeSandboxCreateConfig below.
func (o *Orchestrator) normalizeSandboxCreateDefinition(
	ctx context.Context,
	apiKey, templateRef string,
	metadata map[string]string,
	mmdsHeader *string,
) (types.TemplateID, sandboxCreateConfig, sandboxcfg.MMDSDocument, error) {
	tmpl, err := types.ParseTemplateID(templateRef)
	if err != nil {
		persist := o.resolveTemplateAlias(ctx, apiKey, templateRef)
		if persist == "" {
			return types.TemplateID{}, sandboxCreateConfig{}, sandboxcfg.MMDSDocument{}, err
		}
		if tmpl, err = types.ParseTemplateID(persist); err != nil {
			return types.TemplateID{}, sandboxCreateConfig{}, sandboxcfg.MMDSDocument{}, err
		}
	}
	// Template artifacts, not retention-bounded Build history, own portable
	// runtime defaults. Only this invocation's metadata enters Create here.
	mmds, metadata, err := sandboxcfg.ExtractMMDS(metadata, mmdsHeader, o.mmdsPolicy())
	if err != nil {
		return types.TemplateID{}, sandboxCreateConfig{}, sandboxcfg.MMDSDocument{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	normalized, err := o.normalizeSandboxCreateConfig(tmpl.Profile, metadata)
	if err != nil {
		return types.TemplateID{}, sandboxCreateConfig{}, sandboxcfg.MMDSDocument{}, err
	}
	return tmpl, normalized, mmds, nil
}

// sandboxCreateConfig is pure validation output. It keeps extracted credentials
// separate from metadata and never mutates a request/Command to pass results.
type sandboxCreateConfig struct {
	Workspaces  []workspace.Entry
	Metadata    map[string]string
	Credentials sandboxcfg.Credentials
}

func (o *Orchestrator) normalizeSandboxCreateConfig(profile types.Profile, metadata map[string]string) (sandboxCreateConfig, error) {
	if _, ok := metadata[nativeForkParentKey]; ok {
		return sandboxCreateConfig{}, fmt.Errorf("%w: native fork lineage is host owned", api.ErrBadRequest)
	}
	if _, present := metadata[sandboxcfg.NsIdentity]; present {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %s cannot override core-owned sandbox identity", api.ErrBadRequest, sandboxcfg.NsIdentity)
	}
	// MergeCreateMetadata validates/canonicalizes resource and traffic once and
	// preserves request-only namespaces without inheriting portable defaults.
	metadata, err := sandboxcfg.MergeCreateMetadata(nil, metadata)
	if err != nil {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	metadata, err = sandboxcfg.NormalizeRestoreMetadata(metadata)
	if err != nil {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	metadata, err = sandboxcfg.NormalizeCheckpointMetadata(metadata)
	if err != nil {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	credentials, metadata, err := sandboxcfg.ExtractCredentials(metadata)
	if err != nil {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	if err := o.validateCreateCheckpointMode(metadata); err != nil {
		return sandboxCreateConfig{}, err
	}
	if err := validateSandboxCredentialOverrides(profile, credentials); err != nil {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	spec, err := sandboxcfg.ParseSpec(metadata)
	if err != nil {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	if err := sandboxcfg.ValidateWorkspaceMetadata(spec); err != nil {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	if err := sandboxcfg.ValidateTrafficForProfile(profile, spec.Traffic); err != nil {
		return sandboxCreateConfig{}, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	return sandboxCreateConfig{Metadata: metadata, Credentials: credentials}, nil
}

// sandboxCreateSpec has already-selected identity and validated configuration.
// It is not a wire schema or another public configuration surface.
type sandboxCreateSpec struct {
	NativeParent    string
	PreparedRun     string
	ID              string
	StableID        string
	Cluster         *types.ClusterSandboxContext
	Template        types.TemplateID
	Pair            store.KeyPair
	Config          sandboxCreateConfig
	Env             map[string]string
	TimeoutSeconds  int
	IdleTimeout     *int64
	AutoPauseMemory *bool
	AutoReset       bool
	InitialMMDS     *mmdsInitialRouteSecretValues
}

// acceptSandboxCreate is the sole fresh Sandbox constructor for both direct
// and node-link Create. Source-specific authentication and Hook restrictions
// stay in the adapters; launch ownership and rollback stay in acceptFreshLaunch.
func (o *Orchestrator) acceptSandboxCreate(ctx context.Context, spec sandboxCreateSpec) (*types.Sandbox, *launchAttempt, error) {
	if err := types.ValidateIdleTimeout(spec.IdleTimeout); err != nil {
		return nil, nil, fmt.Errorf("%w: %v", api.ErrBadRequest, err)
	}
	launchMode, err := types.LaunchModeForTemplate(spec.Template.Kind)
	if err != nil {
		return nil, nil, err
	}
	autoPauseMemory := true
	if spec.AutoPauseMemory != nil {
		autoPauseMemory = *spec.AutoPauseMemory
	}
	now := time.Now()
	sb := &types.Sandbox{
		ID: spec.ID, StableIDValue: spec.StableID, IdleTimeout: types.CloneIdleTimeout(spec.IdleTimeout),
		Profile: spec.Template.Profile, TemplateID: spec.Template.String(),
		State: types.StateStarting, LaunchMode: launchMode, AutoPauseMemory: autoPauseMemory, AutoReset: spec.AutoReset,
		RunDir:    nodepath.SandboxRunDir(o.cfg.Paths.RunRoot, spec.ID),
		BaseDir:   nodepath.SandboxBaseDir(o.cfg.Paths.BaseRoot, spec.ID),
		APISecret: spec.Pair.APISecret, ManifestKey: spec.Pair.ManifestKey,
		Metadata: cloneStringMap(spec.Config.Metadata), Env: cloneStringMap(spec.Env),
		CreatedUnix: now.Unix(), DeadlineUnix: now.Add(time.Duration(spec.TimeoutSeconds) * time.Second).Unix(),
	}
	if spec.NativeParent != "" {
		if sb.Metadata == nil {
			sb.Metadata = map[string]string{}
		}
		sb.Metadata[nativeForkParentKey] = spec.NativeParent
	}
	if err := o.prepareCreateWorkspaces(ctx, sb, spec.Config.Workspaces, spec.Template.Kind == types.KindImg); err != nil {
		return nil, nil, err
	}
	if spec.Cluster != nil {
		cluster := *spec.Cluster
		sb.Cluster = &cluster
	}
	// StableID must be final before any service credential is derived or minted.
	if err := materializeSandboxCredentials(sb, spec.Config.Credentials); err != nil {
		return nil, nil, fmt.Errorf("orch: create credentials: %w", err)
	}
	if spec.Template.Profile == types.ProfileE2B {
		sb.EnvdUDS = sb.RunDir + "/envd.sock"
		sb.CiUDS = sb.RunDir + "/ci.sock"
	}
	accepted, attempt, err := o.acceptFreshLaunch(ctx, sb, spec.Template, spec.InitialMMDS, spec.PreparedRun)
	if errors.Is(err, errLaunchClaimed) || errors.Is(err, store.ErrSandboxExists) {
		// Only fresh Create interprets a claimed launch as identity conflict.
		// Preserve the underlying error for internal diagnostics and tests.
		return nil, nil, errors.Join(api.ErrAlreadyExists, err)
	}
	return accepted, attempt, err
}
