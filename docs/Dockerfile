# Builds the docs site, then serves it with nginx.
#
# The theme's SCSS needs the extended Hugo edition, which is a prebuilt
# binary rather than something `go install` produces, since that build is
# gated behind cgo and a bundled libsass.
#
# The theme is a git submodule under docs/themes, so it has to be checked
# out before the build context is assembled:
#
#   git submodule update --init --recursive
#   docker build -f docs/Dockerfile -t websub-docs .
#   docker run --rm -p 8080:80 websub-docs

FROM alpine:3.20 AS build
ARG HUGO_VERSION=0.164.0
RUN apk add --no-cache curl && \
    curl -fsSL "https://github.com/gohugoio/hugo/releases/download/v${HUGO_VERSION}/hugo_extended_${HUGO_VERSION}_linux-amd64.tar.gz" \
      | tar -xz -C /usr/local/bin hugo
WORKDIR /src
COPY docs/ ./docs/
# Not --minify: it strips the inline <script> the mermaid render hook
# injects, silently turning every diagram into a plain text block.
RUN cd docs && hugo --destination /out

FROM nginx:1.27-alpine
COPY --from=build /out /usr/share/nginx/html
EXPOSE 80
