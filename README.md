# iomete-marketplace-jobs
This repo contains marketplace jobs that can run smoothly on IOMETE platform

## Releasing a job

A job is released by CI when its folder has a `Dockerfile` and a `VERSION` file holding one line, `<image>:<version>`:

```
iomete_data_compaction:1.2.14
```

1. In your PR, bump the version, for example to `iomete_data_compaction:1.2.15`. The PR check fails if the version is not higher, is already published, or the image name changed.
2. Merge. The image is built from the job folder and published as `iometerelease.azurecr.io/iomete/<image>:<version>`, and the tag is locked.
3. For a marketplace job, its version is bumped in the platform chart's marketplace ConfigMap, so the marketplace offers the new image with the next platform release.
4. The "Latest Versions" table in the docs is updated, and the commit is tagged `<image>/<version>`.

A merge that does not change `VERSION` releases nothing. Use `make docker-build` to build an image locally. Never push a job image by hand.

### Which registry

Job images contain IOMETE Spark, which is license-gated from platform 4.1.0. New job versions are published only to `iometerelease.azurecr.io`, which needs the pull token that comes with a license or trial. Versions published before that stay on the public `iomete.azurecr.io`.

Platform 4.0.x installs pull from the public registry, so they cannot run new job versions. Bumping a job in the 4.0.x chart to one makes the release candidate fail.

Newer Spark images are only on `iometerelease.azurecr.io` too. Start a Dockerfile from there to use one: `FROM iometerelease.azurecr.io/iomete/spark-py:<version>`. CI signs in on its own. For a local build, run `az acr login --name iometerelease` first.

To release a new job, add its folder with a `Dockerfile` that builds from a clean checkout and a `VERSION` file. For a marketplace job, also add it to `docker.marketplaceJobs` and `bom.yaml` in infra's `iomete-data-plane-enterprise` chart and to `mirrored_marketplace_job_repos` in `terraform/iomete-development-services/container-registry.tf`, so dev can pull it through its internal registry.
