import firebaseRulesPlugin from '@firebase/eslint-plugin-security-rules';

export default [
  {
    ignores: ['dist/**/*', 'public/**/*', 'js/**/*', 'server.js'],
  },
  firebaseRulesPlugin.configs['flat/recommended'],
];
