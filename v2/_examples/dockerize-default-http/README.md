# The chat in a Docker image

```sh
make -i run   # builds the image and starts the container on port 8000
make stop     # ends it with SIGTERM
```

The build context is `v2/`, because `go.mod` replaces the library with this checkout. `make run` first
removes the older container and image; `-i` lets it go on when there is none.
