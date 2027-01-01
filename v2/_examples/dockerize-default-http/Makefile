
IMAGE_NAME=default-http
CONTAINER_NAME=default-http

all: run

run: build
	docker run -d -p 8000:8000 --name $(CONTAINER_NAME) $(IMAGE_NAME):latest

build: clean_up
	docker build -f Dockerfile ../.. -t $(IMAGE_NAME)

clean_up: stop
	docker rm $(CONTAINER_NAME)
	docker rmi $(IMAGE_NAME)

# The shutdown waits up to 10 s for the clients and up to 10 s for HTTP; docker stop alone kills after 10 s.
stop:
	docker stop -t 30 $(CONTAINER_NAME)
