import io
import json
import sys
import types
import unittest
from unittest.mock import patch

# HTTP publication tests do not require an installed E2B SDK.
with patch.dict(sys.modules, {'e2b': types.SimpleNamespace(Sandbox=object)}):
    import prepare


class PausePublicationTest(unittest.TestCase):
    def test_pause_precedes_export_and_restore_resets_identity(self):
        replies = [io.BytesIO(b'{}'), io.BytesIO(b'{"result":"template-test"}')]
        with patch.object(prepare.urllib.request, 'urlopen', side_effect=replies) as call:
            result = prepare.pause_and_publish({'api': 'http://test', 'key': 'key'}, 'seed')
        requests = [x.args[0] for x in call.call_args_list]
        self.assertEqual([r.full_url for r in requests], [
            'http://test/sandboxes/seed/pause', 'http://test/sandboxes/seed/export'])
        self.assertEqual(json.loads(requests[0].data), {'memory': True})
        self.assertEqual(json.loads(requests[1].data), {'toTemplate': True, 'keepSource': True})
        self.assertEqual(result['templateID'], 'template-test')
        self.assertTrue(json.loads(result['metadata']['kuasar-sandbox.restore'])['fork_identity'])

    def test_pause_failure_does_not_publish(self):
        with patch.object(prepare.urllib.request, 'urlopen', side_effect=OSError('pause failed')) as call:
            with self.assertRaises(OSError):
                prepare.pause_and_publish({'api': 'http://test', 'key': 'key'}, 'seed')
        self.assertEqual(call.call_count, 1)

    def test_missing_template_is_rejected(self):
        with patch.object(prepare.urllib.request, 'urlopen', side_effect=[io.BytesIO(b'{}'), io.BytesIO(b'{}')]):
            with self.assertRaises(RuntimeError):
                prepare.pause_and_publish({'api': 'http://test', 'key': 'key'}, 'seed')

class DemandPreparationTest(unittest.TestCase):
    def test_immutable_source_identity_and_reuse(self):
        import tempfile
        from pathlib import Path
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'console').write_text(json.dumps({'api': 'http://test', 'key': 'tenant'}))
            (root / 'image').write_text(json.dumps({'template_id': 'immutable-image', 'source_identity': 'immutable-image'}))
            args = types.SimpleNamespace(console=root/'console', image=root/'image',
                output=root/'catalog', read_budget=0, proxy='http://proxy')
            seed = Mock()
            seed.sandbox_id = 'seed'
            seed.commands.run.return_value = types.SimpleNamespace(exit_code=0,
                stdout=json.dumps({'errors':0, 'application_executed':False}), stderr='')
            sdk = Mock()
            sdk.create.return_value = seed
            with patch.object(prepare, 'Sandbox', sdk), patch.object(prepare, 'pause_and_publish',
                    return_value={'templateID':'snapshot', 'metadata':{}}), patch.object(prepare, 'prime_restore'):
                result = prepare.prepare(args)
                self.assertEqual(result['identity']['source_identity'], 'immutable-image')
                self.assertNotIn('image_digest', result['identity'])
                self.assertEqual(seed.commands.run.call_args.args[0], '/opt/sandbox-runtime/bin/image-metadata / 0')
                self.assertTrue(sdk.create.call_args.kwargs['metadata'])
                prepare.prepare(args)
                self.assertEqual(sdk.create.call_count, 1)
                seed.kill.assert_called_once()
