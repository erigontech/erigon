// html-minifier-terser has no patched release. The site does not need HTML minification, so return the page as is.
// Remove this adapter once Docusaurus no longer depends on html-minifier-terser.
exports.minify = async (html) => html;
