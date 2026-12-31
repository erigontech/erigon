const test = require('node:test');
const assert = require('node:assert/strict');

test('the lockfile resolves html-minifier-terser only to the local adapter', () => {
  const {packages} = require('../package-lock.json');
  const entries = Object.entries(packages).filter(([path, pkg]) =>
    path.endsWith('node_modules/html-minifier-terser') || pkg.name === 'html-minifier-terser');

  assert.ok(entries.length > 0, 'missing html-minifier-terser adapter');
  for (const [path, pkg] of entries) {
    assert.ok(pkg.link && pkg.resolved === 'scripts/html-minifier-compat', path);
  }
});
