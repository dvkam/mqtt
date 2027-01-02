# Releasing the package

Only an owner of the npm package can release. CI builds and tests one tarball for each commit on `main`, and a release publishes that file. Nobody packs it again.

## What you need

- An npm account with [two-factor authentication](https://docs.npmjs.com/configuring-two-factor-authentication).
- npm 11.15.0 or later and the [GitHub CLI](https://cli.github.com/manual/), signed in with `gh auth login`.
- The [GitHub environment](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments) `npm` in the repository settings, with you as a required reviewer and `main` as the only branch. If you are the only reviewer, leave "Prevent self-review" off. Create the environment before the first run of the workflow, because GitHub creates a missing one without any protection.

## Prepare a version

Open a pull request that sets `version` in `package.json` and renames the "Unreleased" section of the [changelog](../CHANGELOG.md) to exactly the new version, for example `## 1.0.0-rc.1`. Search the repository for the old version. For a version without a hyphen, also remove the sentences about a release candidate and the tag `@next` from the README and `llms.txt`. The package contains the README of the commit, so merge the pull request shortly before you publish. Then wait until CI passes on `main`.

A version with a hyphen, such as `1.0.0-rc.2`, gets the npm tag `next`. Every other version gets `latest`.

## Publish the first version

npm accepts a trusted publisher only for a package that exists, so an owner publishes the first version by hand. Use a prerelease such as `1.0.0-rc.1`, and [prepare it](#prepare-a-version) first.

1. Sign in with `npm login`. In a clean checkout of this repository, fetch the tarball that CI tested and publish it. `release-tarball.sh` fails if the directory `release` exists, if the changelog has no section for the version, if CI did not pass or if the tarball has another name or version. The `&&` keeps a failed step from publishing anything.

   ```sh
   export VERSION=1.0.0-rc.1 GITHUB_REPOSITORY=dvkam/mqtt
   git fetch origin main && git switch --detach origin/main \
     && GITHUB_SHA=$(git rev-parse HEAD) bash .github/release-tarball.sh release \
     && npm publish "./release/durable-mqtt-$VERSION.tgz" --tag next --access public
   ```

2. In the package settings on npmjs.com, choose "Require two-factor authentication and disallow tokens".
3. Run `npm dist-tag ls durable-mqtt`. The registry may point `latest` at the first version, whatever tag the command named.
4. [Check and announce the version](#check-and-announce-a-version). A version published by hand has no provenance attestation.

## Release a later version

Sign in with `npm login` if your last sign-in is more than two hours old. The `npm trust` and `npm stage` commands need a session, and npm [ends it after two hours](https://github.blog/changelog/2025-12-09-npm-classic-tokens-revoked-session-based-auth-and-cli-token-management-now-available/).

Before the first run of the workflow, allow it to submit versions. It gets no permission to publish them. An owner still approves each one.

```sh
npm trust github durable-mqtt --file release.yml --repo dvkam/mqtt --env npm --allow-stage-publish
```

Do this on the day of the release and not earlier. The permission [expires](https://docs.npmjs.com/trusted-publishers/#trusted-publisher-configuration-expiry) if no publish succeeds with it within two days. If that happens, delete the expired entry in the package settings on npmjs.com and run the command again.

1. Run the [release workflow](../.github/workflows/release.yml) on `main` with the version, and approve the environment `npm`. The workflow checks the tarball as above, prints its SHA-256 and submits it to the [staging area](https://docs.npmjs.com/staged-publishing) of npm. It stores no npm token.
2. Look at the staged version. `npm stage list durable-mqtt` prints its id, `npm stage view <id>` shows the version and the tag, and `npm stage download <id>` fetches the file. Its SHA-256 has to match the workflow summary. The tag cannot change after staging, so reject a version with the wrong one.
3. Approve it with `npm stage approve <id>` or on npmjs.com. npm asks for the second factor. `npm stage reject <id>` drops it instead.
4. [Check and announce the version](#check-and-announce-a-version).

## Check and announce a version

Set `VERSION` to the version first, for example with `export VERSION=1.0.0-rc.1`.

1. In an empty directory, run `npm init -y` and `npm install "durable-mqtt@$VERSION"`, and run the [echo example](../README.md#node-tcp).
2. Run `npm audit signatures`. For a version from the workflow it has to report a verified attestation as well as a verified signature. The package page on npmjs.com then names the commit and the workflow run.
3. Tag the commit and create a GitHub release with the changelog section as its text. Leave out `--prerelease` for a version without a hyphen.

   ```sh
   gh release create "v$VERSION" --repo dvkam/mqtt --target <commit> --title "$VERSION" --notes-file <file> --prerelease
   ```

A published version cannot be replaced. If it is broken, release a fixed version and mark the broken one with `npm deprecate durable-mqtt@1.0.0 "Use 1.0.1"`.
