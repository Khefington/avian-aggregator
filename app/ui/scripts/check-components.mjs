// House rule: at most one React component per file. oxlint's react/no-multi-comp only sees
// components that return JSX, and most globe layers return null, so this counts every top-level
// PascalCase function, arrow-function const, memo/forwardRef wrapper or Component class.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

const COMPONENT = [
  /^(?:export\s+)?(?:default\s+)?function\s+([A-Z]\w*)/,
  /^(?:export\s+)?const\s+([A-Z]\w*)\s*(?::[^=]+)?=\s*(?:\([^)]*\)|\w+)\s*(?::[^=]+)?=>/,
  /^(?:export\s+)?const\s+([A-Z]\w*)\s*(?::[^=]+)?=\s*(?:React\.)?(?:memo|forwardRef)\(/,
  /^(?:export\s+)?(?:default\s+)?class\s+([A-Z]\w*)\s+extends\s+(?:React\.)?(?:Pure)?Component\b/,
];

function* files(dir) {
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) yield* files(path);
    else if (/\.tsx?$/.test(name)) yield path;
  }
}

let failed = 0;
for (const file of files(process.argv[2] ?? "src")) {
  const found = [];
  for (const line of readFileSync(file, "utf8").split("\n")) {
    for (const re of COMPONENT) {
      const m = line.match(re);
      if (m) found.push(m[1]);
    }
  }
  if (found.length > 1) {
    failed++;
    console.error(`${file}: ${found.length} components (${found.join(", ")}); one per file`);
  }
}
if (failed) process.exit(1);
