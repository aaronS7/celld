import { env } from "cloudflare:workers";

const celldMetadata = env.CELLD_VERSION_METADATA;
const cloudflareMetadata = env.CF_VERSION_METADATA;

// These run once when the isolate starts, proving imported env is ready before
// module evaluation and showing both supported names in the celld node logs.
console.log("env.CELLD_VERSION_METADATA", celldMetadata);
console.log("env.CF_VERSION_METADATA", cloudflareMetadata);

export default {
  fetch() {
    return Response.json({
      celld: celldMetadata,
      cloudflare: cloudflareMetadata,
      sameObject: Object.is(celldMetadata, cloudflareMetadata),
      frozen: Object.isFrozen(celldMetadata),
    });
  },
};
