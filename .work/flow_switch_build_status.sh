if test -f /tmp/entsoe-flow-switch-ebe58cc-build.ok; then echo BUILD_OK; elif test -f /tmp/entsoe-flow-switch-ebe58cc-build.failed; then echo BUILD_FAILED; else echo BUILD_RUNNING; fi
tail -15 /tmp/entsoe-flow-switch-ebe58cc-build.log
