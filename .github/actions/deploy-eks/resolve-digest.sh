#!/usr/bin/env bash
# Print the manifest digest (sha256:...) an image tag points at right now.
#
#   resolve-digest.sh <image>:<tag>
#
# deploy-eks deploys `<image>:<tag>@<digest>` instead of the bare tag. With
# a mutable tag (main) and imagePullPolicy IfNotPresent, a node that already
# holds an older image under that tag keeps running it: on 2026-11-29 a prod
# redeploy of the SaaS cell restarted every pod on the stale :main. A digest
# is pulled whenever a node does not have exactly that image, and the
# Deployment records which build is running.
#
# Supports Docker Hub (docker.io, `owner/repo`) and ECR
# (`<account>.dkr.ecr.<region>.amazonaws.com/<repo>`, via the AWS CLI's
# credentials). Anything else is an error, never a silent fallback to the tag.
# Set DOCKERHUB_USERNAME/DOCKERHUB_TOKEN for a private Docker Hub repository.
set -euo pipefail

ref="${1:?usage: resolve-digest.sh <image>:<tag>}"
if [[ "$ref" == *@sha256:* ]]; then
  echo "${ref##*@}"
  exit 0
fi
image="${ref%:*}"
tag="${ref##*:}"
if [[ -z "$image" || -z "$tag" || "$image" == "$ref" ]]; then
  echo "resolve-digest: '$ref' is not <image>:<tag>" >&2
  exit 2
fi

if [[ "$image" =~ ^([0-9]{12})\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com/(.+)$ ]]; then
  digest=$(aws ecr describe-images \
    --registry-id "${BASH_REMATCH[1]}" --region "${BASH_REMATCH[2]}" \
    --repository-name "${BASH_REMATCH[3]}" --image-ids "imageTag=${tag}" \
    --query 'imageDetails[0].imageDigest' --output text)
elif [[ "$image" != *.*/* ]]; then
  repo="${image#docker.io/}"
  [[ "$repo" == */* ]] || repo="library/${repo}"
  auth=()
  if [[ -n "${DOCKERHUB_USERNAME:-}" && -n "${DOCKERHUB_TOKEN:-}" ]]; then
    auth=(-u "${DOCKERHUB_USERNAME}:${DOCKERHUB_TOKEN}")
  fi
  token=$(curl -fsS ${auth[@]+"${auth[@]}"} \
    "https://auth.docker.io/token?service=registry.docker.io&scope=repository:${repo}:pull" |
    grep -o '"token": *"[^"]*"' | head -1 | cut -d'"' -f4)
  # HEAD, so it does not count against Docker Hub's pull rate limit. Accept
  # the index types first: the digest of a multi-arch image is its index.
  digest=$(curl -fsSI \
    -H "Authorization: Bearer ${token}" \
    -H "Accept: application/vnd.oci.image.index.v1+json" \
    -H "Accept: application/vnd.docker.distribution.manifest.list.v2+json" \
    -H "Accept: application/vnd.oci.image.manifest.v1+json" \
    -H "Accept: application/vnd.docker.distribution.manifest.v2+json" \
    "https://registry-1.docker.io/v2/${repo}/manifests/${tag}" |
    tr -d '\r' | awk -F': ' 'tolower($1)=="docker-content-digest" {print $2}')
else
  echo "resolve-digest: unsupported registry for '$image'" >&2
  exit 2
fi

if [[ ! "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "resolve-digest: no digest for '$ref' (got '${digest}')" >&2
  exit 1
fi
echo "$digest"
