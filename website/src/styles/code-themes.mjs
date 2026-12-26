// Syntax colours for the docs, drawn from the landing page's reds and warm browns.
const theme = (name, type, c) => ({
  name,
  type,
  colors: { 'editor.background': c.bg, 'editor.foreground': c.ink },
  tokenColors: [
    { settings: { foreground: c.ink, background: c.bg } },
    { scope: ['comment', 'punctuation.definition.comment'], settings: { foreground: c.comment } },
    { scope: ['keyword', 'storage', 'keyword.operator.word'], settings: { foreground: c.keyword, fontStyle: 'bold' } },
    { scope: ['keyword.operator', 'punctuation'], settings: { foreground: c.ink, fontStyle: '' } },
    { scope: ['string', 'punctuation.definition.string'], settings: { foreground: c.string } },
    { scope: ['constant', 'constant.numeric', 'variable', 'constant.character.escape'], settings: { foreground: c.number } },
    { scope: ['entity.name.function', 'support.function', 'entity.name.command'], settings: { foreground: c.name } },
  ],
});

export const codeThemes = [
  theme('lamina-dark', 'dark', {
    bg: '#1d0809', ink: '#f8e6de', comment: '#b98d83', keyword: '#ff7a63', string: '#eebf8b', number: '#ffb3a3', name: '#ffd3c7',
  }),
  theme('lamina-light', 'light', {
    bg: '#efe7dd', ink: '#2b0306', comment: '#76534a', keyword: '#a31618', string: '#754200', number: '#8c2f12', name: '#5e0305',
  }),
];
