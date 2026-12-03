image := iomete.azurecr.io/iomete/managed-catalog-audit
tag   := 0.1.0

.PHONY: test
test:
	python -m unittest discover -s test -v

.PHONY: docker-push
docker-push:
	docker buildx build --platform linux/amd64,linux/arm64 -f infra/Dockerfile -t ${image}:${tag} --push . --sbom=true --provenance=true
	@echo ${image}
	@echo ${tag}
