import { createElement, Fragment } from 'react';
import { useSeen } from '../lib/hooks';

/**
 * A heading whose words rise into place once, when it first comes into view.
 * Screen readers get the sentence as one string; the split words are presentational.
 * With reduced motion (or before the observer fires without motion allowed) the text is simply there.
 */
export function Kinetic(props: { as?: 'h1' | 'h2' | 'h3'; text: string; id?: string; className?: string }) {
  const [ref, seen] = useSeen<HTMLHeadingElement>();
  const words = props.text.split(/\s+/).filter(Boolean);
  return createElement(
    props.as ?? 'h2',
    { ref, id: props.id, className: `kinetic${seen ? ' is-in' : ''}${props.className ? ` ${props.className}` : ''}` },
    <span className="sr-only">{props.text}</span>,
    <span aria-hidden="true">
      {words.map((w, i) => (
        <Fragment key={i}>
          <span className="kinetic__mask">
            <span className="kinetic__word" style={{ transitionDelay: `${Math.min(i, 12) * 55}ms` }}>{w}</span>
          </span>{' '}
        </Fragment>
      ))}
    </span>,
  );
}
