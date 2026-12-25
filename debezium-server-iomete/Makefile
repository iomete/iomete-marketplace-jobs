docker_image := iometerelease.azurecr.io/iomete/debezium-server-iomete
docker_tag := 2.0.0

docker-build:
	# Run this for one time: docker buildx create --use
	docker build -f Dockerfile -t ${docker_image}:${docker_tag} .
	@echo ${docker_image}
	@echo ${docker_tag}
