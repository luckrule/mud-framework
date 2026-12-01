/**
 * @typedef {object} CommentToken
 * @property {string} value
 */

/**
 * @typedef {object} RuleContext
 * @property {{ getAllComments(): CommentToken[] }} sourceCode
 * @property {(options: { node: CommentToken; messageId: string }) => void} report
 */

const directive = /^(?:oxlint|eslint)-disable(?:-next-line|-line)?(?=\s|$)/u;

export default {
  meta: { name: 'mud-framework' },
  rules: {
    'require-disable-reason': {
      meta: {
        type: 'problem',
        schema: [],
        messages: {
          missing:
            'Disable directives must have -- followed by a reason containing a non-marker character.',
        },
      },
      /** @param {RuleContext} context */
      create(context) {
        return {
          Program() {
            for (const comment of context.sourceCode.getAllComments()) {
              const text = comment.value
                .split(/\r?\n/u)
                .map((line) => line.replace(/^\s*\*(?:\s|$)/u, ''))
                .join('\n')
                .trim();
              const match = directive.exec(text);
              if (!match) continue;
              const separator = text.indexOf('--', match[0].length);
              const reason =
                separator === -1 ? '' : text.slice(separator + 2).trim();
              const visibleReason = reason.replaceAll(/[\s*\-\p{Cf}]/gu, '');
              if (separator === -1 || visibleReason === '') {
                context.report({ node: comment, messageId: 'missing' });
              }
            }
          },
        };
      },
    },
  },
};
