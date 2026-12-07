import React, { useEffect, useRef, useState } from 'react';
import { Modal } from 'antd';
import { fitRect, gestureRect } from './editorModalBounds.mjs';
import './editor-modal.css';

function viewport() {
  const v = window.visualViewport;
  return { x: v?.offsetLeft ?? 0, y: v?.offsetTop ?? 0,
    width: v?.width ?? document.documentElement.clientWidth,
    height: v?.height ?? document.documentElement.clientHeight };
}

export default function EditorModal({ title, width, style, className = '', children, ...props }) {
  const [view, setView] = useState(() => typeof window === 'undefined'
    ? { x: 0, y: 0, width: 1024, height: 768 } : viewport());
  const [normal, setNormal] = useState(null);
  const [maximized, setMaximized] = useState(false);
  const drag = useRef(null);
  const open = props.open ?? props.visible;

  useEffect(() => {
    if (!open) {
      drag.current = null;
      setNormal(null);
      setMaximized(false);
      return;
    }
    const update = () => setView(viewport());
    update();
    window.addEventListener('resize', update);
    const visual = window.visualViewport;
    visual?.addEventListener('resize', update);
    visual?.addEventListener('scroll', update);
    return () => {
      window.removeEventListener('resize', update);
      visual?.removeEventListener('resize', update);
      visual?.removeEventListener('scroll', update);
    };
  }, [open]);

  function gesture(mode) {
    return {
      onPointerDown(e) {
        if (maximized || !e.isPrimary || e.button !== 0 || drag.current) return;
        if (mode === 'move' && e.target.closest('button,a,input,select,textarea,[role="button"],[contenteditable="true"]')) return;
        const box = e.currentTarget.closest('[role="dialog"]').getBoundingClientRect();
        drag.current = { id: e.pointerId, x: e.clientX, y: e.clientY,
          rect: { x: box.left - view.x, y: box.top - view.y, width: box.width, height: box.height } };
        e.currentTarget.setPointerCapture(e.pointerId);
        e.preventDefault();
      },
      onPointerMove(e) {
        const start = drag.current;
        if (start?.id === e.pointerId) setNormal(gestureRect(start.rect, mode, e.clientX - start.x, e.clientY - start.y, view));
      },
      onLostPointerCapture(e) { if (drag.current?.id === e.pointerId) drag.current = null; },
    };
  }

  const rect = maximized ? { x: 0, y: 0, width: view.width, height: view.height }
    : normal && fitRect(normal, view);
  const height = rect?.height ?? Math.min(680, view.height, Math.max(200, view.height - 32));
  const toggleLabel = maximized ? '还原' : '最大化';
  return <Modal {...props} className={`editor-modal-window ${className}`} width={rect?.width ?? width}
    style={{ ...style, position: 'fixed', margin: 0, paddingBottom: 0, height,
      maxWidth: rect ? view.width : Math.max(1, view.width - 16),
      top: view.y + (rect?.y ?? (view.height - height) / 2),
      left: view.x + (rect?.x ?? view.width / 2), translate: rect ? 'none' : '-50% 0' }}
    title={<div className="editor-modal-bar">
      <div className="editor-modal-grip" data-movable={!maximized} {...gesture('move')}>{title}</div>
      <button type="button" className="editor-modal-toggle" aria-label={toggleLabel} title={toggleLabel}
        onClick={() => setMaximized(v => !v)}>{maximized ? '❐' : '□'}</button>
    </div>}>
    {children}
    {!maximized && <span aria-hidden="true" className="editor-modal-resize" {...gesture('resize')} />}
  </Modal>;
}
