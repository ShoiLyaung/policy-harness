// RFC 8785 uses ECMAScript scalar serialization and UTF-16 key ordering.
const { createHash } = require("node:crypto");
const { readFileSync } = require("node:fs");

function canonical(value) {
  if (Array.isArray(value)) {
    return "[" + value.map(canonical).join(",") + "]";
  }
  if (value !== null && typeof value === "object") {
    const fields = Object.keys(value).sort().map(
      key => JSON.stringify(key) + ":" + canonical(value[key])
    );
    return "{" + fields.join(",") + "}";
  }
  return JSON.stringify(value);
}

const data = JSON.parse(readFileSync(0, "utf8"));
process.stdout.write("sha256:" + createHash("sha256").update(canonical(data)).digest("hex"));
