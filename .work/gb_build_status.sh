tail -n 12 /tmp/entsoe-gb-4e07022-build.log
for result in ok failed; do if test -f /tmp/entsoe-gb-4e07022-build.$result; then echo BUILD_RESULT=$result; fi; done
