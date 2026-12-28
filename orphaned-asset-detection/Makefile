docker_image := iometerelease.azurecr.io/iomete/orphaned-asset-detection
docker_tag := latest

test:
	pytest --capture=no --log-cli-level=DEBUG

docker-build:
	docker build -f docker/Dockerfile -t ${docker_image}:${docker_tag} .
	@echo ${docker_image}:${docker_tag}

install-dev-requirements:
	pip install -e ".[dev]"

run:
	python driver.py
