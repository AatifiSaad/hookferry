# One Dockerfile for every service. Choose which one with:
#   docker build --build-arg SERVICE=api .
FROM golang:1.26-alpine AS build
WORKDIR /src
# Dependencies change rarely, so they get their own cached layer.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

# No shell and no package manager: a small image with little to attack.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
ENTRYPOINT ["/app"]
