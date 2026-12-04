package orch

import (
	"context"
	"github.com/kuasar-sandbox/orchestrator/config"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestImageTemplateDemandPreparationSinglePublication(t *testing.T) {
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 required for worker integration")
	}
	o := testOrch(t)
	dir := filepath.Join(t.TempDir(), "private")
	image := types.TemplateID{Profile: types.ProfileE2B, Kind: types.KindImg, Ref: "manifest://" + strings.Repeat("a", 64)}.String()
	snapshot := types.TemplateID{Profile: types.ProfileE2B, Kind: types.KindSnp, Ref: "manifest://" + strings.Repeat("b", 64)}.String()
	script := `import sys,json,hashlib,pathlib,time
r=json.load(sys.stdin);p=pathlib.Path(r['output']);time.sleep(.05)
with open(p.parent/'calls','a') as f:f.write('1\n')
x={'identity':{'image_template':r['template_id'],'credential_fingerprint':hashlib.sha256(r['api_key'].encode()).hexdigest()},'application_started':False,'template':{'templateID':sys.argv[1],'metadata':{'kuasar-sandbox.restore':'{"fork_identity":true}'}}}
p.write_text(json.dumps(x))
`
	o.cfg.ImageTemplatePreparation = &config.ImageTemplatePreparationConfig{Directory: dir, Command: []string{py, "-c", script, snapshot}}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := o.selectImageTemplateContext(context.Background(), api.CreateReq{TemplateID: image, APIKey: "tenant"})
			if err == nil && got.TemplateID != snapshot {
				t.Error("template not selected")
			}
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	calls, err := os.ReadFile(filepath.Join(dir, "calls"))
	if err != nil || string(calls) != "1\n" {
		t.Fatal(string(calls), err)
	}
	got, err := o.selectImageTemplateContext(context.Background(), api.CreateReq{TemplateID: image, APIKey: "tenant", Metadata: map[string]string{"seed": "yes"}})
	if err != nil || got.TemplateID != image {
		t.Fatal("custom initialization must not recurse", err)
	}
}
func TestImageTemplateDemandPreparationFailure(t *testing.T) {
	o := testOrch(t)
	o.cfg.ImageTemplatePreparation = &config.ImageTemplatePreparationConfig{Directory: filepath.Join(t.TempDir(), "private"), Command: []string{"/bin/false"}}
	_, err := o.ensureImageTemplate(context.Background(), api.CreateReq{TemplateID: "image", APIKey: "secret"})
	if err == nil {
		t.Fatal("failure accepted")
	}
}
