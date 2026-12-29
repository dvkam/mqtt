# Releasing the package

Only an owner of the npm package can release. CI builds and tests one tarball for each commit on `main`, and a release publishes that file. Nobody packs it again.

## Before the first release

npm accepts a trusted publisher only for a package that exists, so an owner publishes the first version by hand. Use a prerelease such as `1.0.0-rc.1`.

1. Create an npm account with two-factor authentication, or choose an existing one.
2. Create the [GitHub environment](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments) `npm` in the repository settings. Add yourself as a required reviewer and allow only the branch `main`.
3. Follow [Prepare a version](#prepare-a-version).
4. Fetch the tarball that CI tested and publish it. The script stops if the changelog has no section for the version, if CI did not pass or if the tarball has another name or version.

   ```sh
   export VERSION=1.0.0-rc.1 GITHUB_REPOSITORY=dvkam/mqtt GITHUB_SHA=$(git rev-parse origin/main)
   bash .github/release-tarball.sh ./release
   npm login
   npm publish ./release/durable-mqtt-$VERSION.tgz --tag next --access public
   ```

5. Let the workflow submit later versions. It gets no permission to publish them. An owner still approves each one.

   ```sh
   npm trust github durable-mqtt --file release.yml --repo dvkam/mqtt --env npm --allow-stage-publish
   ```

6. In the package settings on npmjs.com, choose "Require two-factor authentication and disallow tokens".

Run `npm dist-tag ls durable-mqtt` afterwards. The registry may point `latest` at the first version, whatever tag the command named.

## Prepare a version

Open a pull request that sets `version` in `package.json` and renames the "Unreleased" section of the [changelog](../CHANGELOG.md) to exactly `## 1.0.0`, with the new version. Search the repository for the old version, because the README and the playground name the tarball. Merge it and wait until CI passes on `main`.

A version with a hyphen, such as `1.0.0-rc.2`, gets the npm tag `next`. Every other version gets `latest`.

## Release a version

1. Run the [release workflow](../.github/workflows/release.yml) on `main` with the version, and approve the environment `npm`. The workflow checks the tarball as above, prints its SHA-256 and submits it to the [staging area](https://docs.npmjs.com/staged-publishing) of npm. It stores no npm token.
2. Look at the staged version. `npm stage list durable-mqtt` prints its id, and `npm stage download <id>` fetches the file. Its SHA-256 has to match the workflow summary.
3. Approve it with `npm stage approve <id>` or on npmjs.com. npm asks for the second factor. `npm stage reject <id>` drops it instead.
4. Install the version from npm in an empty directory, run the [echo example](../README.md#node-tcp) and check the provenance with `npm audit signatures`.
5. Tag the commit and create a GitHub release with the changelog section as its text.

A published version cannot be replaced. If it is broken, release a fixed version and mark the broken one with `npm deprecate durable-mqtt@1.0.0 "Use 1.0.1"`.
