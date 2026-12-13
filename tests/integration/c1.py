import argparse
import unittest

from fixture import save, setup

if not __debug__:
    raise RuntimeError("验收入口不能禁用断言")
parser = argparse.ArgumentParser()
parser.add_argument("stage", choices=("sample", "preflight", "control", "all"))
stage = parser.parse_args().stage
setup(stage)
if stage in ("sample", "all"):
    import sample

    sample.main()
if stage in ("preflight", "all"):
    import check_env

    suite = unittest.defaultTestLoader.discover("backend/tests", pattern="test_manifest.py")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    assert result.testsRun and result.wasSuccessful() and not result.skipped
    save("manifest-tests", {"passed": result.testsRun})
    check_env.main()
if stage in ("control", "all"):
    import control

    control.main()
save("passed", {"stage": stage})
