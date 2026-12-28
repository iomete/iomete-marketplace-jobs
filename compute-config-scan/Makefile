docker_image := iometerelease.azurecr.io/iomete/compute-config-scan
# Released by CI when VERSION changes on main, see the repo README.
docker_tag := $(shell cut -d: -f2 VERSION)

test:
	python -m pytest tests/

docker-build:
	docker build -f Dockerfile -t ${docker_image}:${docker_tag} .
	@echo ${docker_image}:${docker_tag}
