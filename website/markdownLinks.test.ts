import {describe, expect, it} from 'vitest';
import {resolveMarkdownLinks} from './markdownLinks';

const resolve = (sourceFilePath: string, url: string) => {
  const hook = resolveMarkdownLinks();
  if (typeof hook !== 'function') throw new Error('the hook is a function');
  return hook({sourceFilePath, url, node: {type: 'link', url, children: []}});
};

const translation = 'i18n/ru/docusaurus-plugin-content-docs/current';

describe('resolveMarkdownLinks', () => {
  it('links a translated page to a neighbour without a translation', () => {
    expect(resolve(`${translation}/guides/scaling.md`, '../components/time/index.md')).toBe(
      '/components/time/',
    );
  });

  it('links an English page to a neighbour that has a translation', () => {
    expect(
      resolve('../docs/components/time/index.md', '../../architecture/queues/waking.md#a-heading'),
    ).toBe('/architecture/queues/waking/#a-heading');
  });

  it('refuses a page that does not exist, and one outside the docs', () => {
    for (const url of ['./missing.md', '../../../README.md']) {
      expect(() => resolve('../docs/components/time/index.md', url)).toThrow('does not resolve');
    }
  });
});
