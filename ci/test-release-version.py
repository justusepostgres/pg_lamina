import runpy
import unittest

validate = runpy.run_path('ci/release-version.py')['validate']


class ReleaseVersionTests(unittest.TestCase):
    def test_supported_versions(self):
        for tag in ('v0.2.0', 'v0.2.0-rc.1', 'v0.2.0-rc.12'):
            self.assertEqual(validate(tag, '0.2.0'), tag[1:])

    def test_reject_mismatch_and_unsafe_tags(self):
        for tag in ('v0.1.0-rc.1', '0.2.0', 'v0.2.0-rc.0', 'v0.2.0-rc.01',
                    'v0.2.0-rc.1/extra', 'v0.2.0;echo bad', 'v00.2.0'):
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                validate(tag, '0.2.0')


unittest.main()
