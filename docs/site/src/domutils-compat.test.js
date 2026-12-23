const test = require('node:test');
const assert = require('node:assert/strict');
const {createRequire} = require('node:module');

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
