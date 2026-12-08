import { useCallback, useEffect, useId, useLayoutEffect, useRef, useState, type ReactNode } from 'react';

interface Props {
  text?: string;
  className?: string;
  centered?: boolean;
  children: (descriptionId: string | undefined) => ReactNode;
}

// Wait briefly on pointer hover so sweeping across rows doesn't flicker tooltips; exit is instant
const HOVER_OPEN_DELAY_MS = 80;

export default function Tooltip({ text, className = '', centered = false, children }: Props) {
  const id = useId();
  const anchorRef = useRef<HTMLSpanElement>(null);
  const tooltipRef = useRef<HTMLSpanElement>(null);
  const openTimer = useRef<number | undefined>(undefined);
  const [open, setOpen] = useState(false);
  const visible = Boolean(text) && open;

  const clearOpenTimer = useCallback(() => {
    window.clearTimeout(openTimer.current);
    openTimer.current = undefined;
  }, []);

  const showSoon = useCallback(() => {
    clearOpenTimer();
    openTimer.current = window.setTimeout(() => setOpen(true), HOVER_OPEN_DELAY_MS);
  }, [clearOpenTimer]);

  const showNow = useCallback(() => {
    clearOpenTimer();
    setOpen(true);
  }, [clearOpenTimer]);

  const hideNow = useCallback(() => {
    clearOpenTimer();
    setOpen(false);
  }, [clearOpenTimer]);

  useEffect(() => clearOpenTimer, [clearOpenTimer]);

  useEffect(() => {
    if (!visible) return;
    const dismissOnEscape = (event: KeyboardEvent) => {
      if (event.key === 'Escape') hideNow();
    };
    window.addEventListener('keydown', dismissOnEscape);
    return () => window.removeEventListener('keydown', dismissOnEscape);
  }, [visible, hideNow]);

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
      const clampedLeft = Math.max(edge, Math.min(idealLeft, maxLeft));
      const arrowX = Math.max(10, Math.min(left + width / 2 - clampedLeft, tooltipWidth - 10));
      tooltip.style.left = `${clampedLeft}px`;
      tooltip.style.top = `${top - tooltip.offsetHeight}px`;
      tooltip.style.setProperty('--arrow-x', `${arrowX}px`);
    };
    position();
    window.addEventListener('resize', position);
    window.addEventListener('scroll', position, true);
    const observer = new IntersectionObserver(([entry]) => {
      if (!entry.isIntersecting) hideNow();
    });
    observer.observe(anchor);
    return () => {
      window.removeEventListener('resize', position);
      window.removeEventListener('scroll', position, true);
      observer.disconnect();
    };
  }, [centered, visible, text, hideNow]);

  return (
    <span
      ref={anchorRef}
      className={`relative inline-flex shrink-0 ${className}`}
      onPointerEnter={(event) => {
        if (event.pointerType !== 'touch') showSoon();
      }}
      onPointerLeave={(event) => {
        if (event.pointerType !== 'touch') hideNow();
      }}
      onFocus={showNow}
      onBlur={hideNow}
      onClick={showNow}
    >
      {children(text ? id : undefined)}
      {text && (
        <span
          ref={tooltipRef}
          id={id}
          role="tooltip"
          aria-hidden={!visible}
          data-open={visible ? 'true' : 'false'}
          className={`tooltip-wrap ${centered ? 'fixed tooltip-centered' : 'absolute right-0 bottom-full tooltip-end'} z-30 w-max max-w-[calc(100vw-4rem)] pb-2`}
        >
          <span className="tooltip-bubble">
            {text}
            <span className="tooltip-arrow" aria-hidden="true" />
          </span>
        </span>
      )}
    </span>
  );
}
