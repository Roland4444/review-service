"""Offline regression for the safe Nginx config installer."""
import importlib.util
import pathlib
import unittest

p=pathlib.Path(__file__).resolve().parents[1]/'deploy/install-review-websocket-nginx.py'
spec=importlib.util.spec_from_file_location('install',p)
mod=importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

BASE='server {\n  location ^~ /sbis-review/ {\n    proxy_pass http://127.0.0.1:8091/;\n  }\n}\n'
class NginxLive(unittest.TestCase):
    def test_insert(self):
        new=mod.transform(BASE)
        self.assertEqual(new.count(mod.START),1)
        self.assertEqual(new.count('location = /sbis-review/live'),1)
        self.assertIn('proxy_pass http://127.0.0.1:8091/;',new)
    def test_idempotent(self):
        new=mod.transform(BASE)
        self.assertEqual(mod.transform(new),new)
    def test_two_servers(self):
        new=mod.transform(BASE+BASE)
        self.assertEqual(new.count(mod.START),2)
        self.assertEqual(mod.transform(new),new)
    def test_unknown_upstream(self):
        with self.assertRaises(ValueError):
            mod.transform(BASE.replace('8091','9999'))
    def test_custom_socket(self):
        with self.assertRaises(ValueError):
            mod.transform(BASE.replace('  location','  location = /sbis-review/live {}\n  location'))

if __name__=='__main__': unittest.main()
