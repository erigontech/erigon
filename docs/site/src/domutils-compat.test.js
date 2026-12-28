const test = require('node:test');
const assert = require('node:assert/strict');
const {createRequire} = require('node:module');

test('the lockfile uses only the domutils release pinned by the adapter', () => {
  const {packages} = require('../package-lock.json');
  const {dependencies} = require('../scripts/domutils-compat/package.json');
  const pin = dependencies['domutils-patched'];
  let foundAlias = false;

  for (const [path, pkg] of Object.entries(packages)) {
    if (pkg.link && pkg.resolved === 'scripts/domutils-compat') continue;
    if (path.endsWith('/domutils-patched')) {
      assert.equal(pkg.name, 'domutils', path);
      foundAlias = true;
    }
    if (path.endsWith('/domutils') || pkg.name === 'domutils') {
      assert.equal(`npm:domutils@${pkg.version}`, pin, path);
    }
  }
  assert.ok(foundAlias, 'missing domutils-patched alias');
});

test('local search can select headings and extract their text', () => {
  const fromSearch = createRequire(require.resolve('@easyops-cn/docusaurus-search-local'));
  const $ = fromSearch('cheerio').load('<article><h2>Run <em>Erigon</em></h2></article>');
  assert.equal($('article').find('h2').text(), 'Run Erigon');
});

test('webpack can render build errors with the same DOM utilities', () => {
  const fromCore = createRequire(require.resolve('@docusaurus/core/package.json'));
  const fromPlugin = createRequire(fromCore.resolve('html-webpack-plugin'));
  const PrettyError = fromPlugin('pretty-error');
  const printer = new PrettyError();
  assert.match(printer.render(new Error('Invalid heading')), /Invalid heading/);
});
