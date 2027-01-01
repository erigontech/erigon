// Cheerio and renderkid still use the domhandler predicates exported by
// domutils 2 and 3. Remove this adapter once both paths support domutils 4.
export * from 'domutils-patched';
export {isTag, isCDATA, isText, isComment, isDocument, hasChildren} from 'domhandler';
