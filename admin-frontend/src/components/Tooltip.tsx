import { useEffect, useId, useLayoutEffect, useRef, useState, type ReactNode } from 'react';

interface Props {
  text?: string;
  className?: string;
  centered?: boolean;
  children: (descriptionId: string | undefined) => ReactNode;
}

export default function Tooltip({ text, className = '', centered = false, children }: Props) {
  const id = useId();
  const anchorRef = useRef<HTMLSpanElement>(null);
  const tooltipRef = useRef<HTMLSpanElement>(null);
  const [open, setOpen] = useState(false);
  const visible = Boolean(text) && open;

  useEffect(() => {
    if (!visible) return;
    const dismissOnEscape = (event: KeyboardEvent) => {
      if (event.key === 'Escape') setOpen(false);
    };
    window.addEventListener('keydown', dismissOnEscape);
    return () => window.removeEventListener('keydown', dismissOnEscape);
  }, [visible]);

  useLayoutEffect(() => {
    const anchor = anchorRef.current;
    const tooltip = tooltipRef.current;
    if (!centered || !visible || !anchor || !tooltip) return;

    const position = () => {
      const { left, top, width } = anchor.getBoundingClientRect();
      const tooltipWidth = tooltip.offsetWidth;
      const edge = 8;
      const idealLeft = left + (width - tooltipWidth) / 2;
      const maxLeft = document.documentElement.clientWidth - tooltipWidth - edge;
      tooltip.style.left = `${Math.max(edge, Math.min(idealLeft, maxLeft))}px`;
      tooltip.style.top = `${top - tooltip.offsetHeight}px`;
    };
    position();
    window.addEventListener('resize', position);
    window.addEventListener('scroll', position, true);
    const observer = new IntersectionObserver(([entry]) => {
      if (!entry.isIntersecting) setOpen(false);
    });
    observer.observe(anchor);
    return () => {
      window.removeEventListener('resize', position);
      window.removeEventListener('scroll', position, true);
      observer.disconnect();
      tooltip.style.removeProperty('left');
      tooltip.style.removeProperty('top');
    };
  }, [centered, visible, text]);

  return (
    <span
      ref={anchorRef}
      className={`relative inline-flex shrink-0 ${className}`}
      onPointerEnter={(event) => {
        if (event.pointerType !== 'touch') setOpen(true);
      }}
      onPointerLeave={(event) => {
        if (event.pointerType !== 'touch') setOpen(false);
      }}
      onFocus={() => setOpen(true)}
      onBlur={() => setOpen(false)}
      onClick={() => setOpen(true)}
    >
      {children(text ? id : undefined)}
      {text && (
        <span
          ref={tooltipRef}
          id={id}
          role="tooltip"
          hidden={!visible}
          className={`${centered ? 'fixed' : 'absolute right-0 bottom-full'} z-10 w-max max-w-[calc(100vw-4rem)] pb-1`}
        >
          <span className="block rounded-md bg-[var(--color-text-primary)] px-2 py-1 text-xs whitespace-pre-line text-[var(--color-surface)] shadow-sm">
            {text}
          </span>
        </span>
      )}
    </span>
  );
}
