if test -f /tmp/entsoe-ui-schedule-cba3b03-build.ok; then echo BUILD_OK; elif test -f /tmp/entsoe-ui-schedule-cba3b03-build.failed; then echo BUILD_FAILED; else echo BUILD_RUNNING; fi
tail -12 /tmp/entsoe-ui-schedule-cba3b03-build.log
