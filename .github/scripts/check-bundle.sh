#!/usr/bin/env bash
# Builds the bundle a release would upload to Maven Central and fails on stray files. The upload
# itself goes to a closed local port with dummy credentials, so the build is expected to fail there.
set -euo pipefail

bundle=target/central-publishing/central-bundle.zip
sed -i 's/-SNAPSHOT<\/version>/<\/version>/' pom.xml
version="$(./mvnw -B -q help:evaluate -Dexpression=project.version -DforceStdout)"

./mvnw -B -s .github/scripts/no-credentials-settings.xml -P release clean deploy \
    -DskipTests -Dgpg.skip=true -Dspotless.check.skip=true \
    -DcentralBaseUrl=http://127.0.0.1:9 > bundle.log 2>&1 || true
if [ ! -f "$bundle" ]; then
    tail -50 bundle.log
    echo "::error::No bundle was built"
    exit 1
fi

files="$(unzip -Z1 "$bundle" | tr '\\' '/' | sort)"
echo "$files"
artifact="io/github/enesdurmus/mqtt-spring-boot-starter/$version/mqtt-spring-boot-starter-$version"
for suffix in .pom .jar -sources.jar -javadoc.jar; do
    grep -qxF "$artifact$suffix" <<< "$files" || { echo "::error::Missing $artifact$suffix"; exit 1; }
done
if stray="$(grep -vE "^$artifact(-sources|-javadoc)?\.(jar|pom)(\.(md5|sha1|sha256|sha512))?$" <<< "$files")"; then
    echo "::error::Unexpected files in the bundle:" $stray
    exit 1
fi
