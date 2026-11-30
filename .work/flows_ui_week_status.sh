if test -f /tmp/entsoe-ui-week-20261124-20261130.ok; then echo WEEK_OK; elif test -f /tmp/entsoe-ui-week-20261124-20261130.failed; then echo WEEK_FAILED; else echo WEEK_RUNNING; fi
tail -22 /tmp/entsoe-ui-week-20261124-20261130.log
