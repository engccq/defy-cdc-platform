const clamp = (n, min, max) => Math.max(Math.min(min, max), Math.min(n, max));

// Coordinates are relative to the visible viewport, including after pinch zoom.
export function fitRect(rect, view) {
  const width = clamp(rect.width, 280, view.width);
  const height = clamp(rect.height, 200, view.height);
  return {
    x: clamp(rect.x, 0, view.width - width),
    y: clamp(rect.y, 0, view.height - height),
    width, height,
  };
}

export function gestureRect(start, mode, dx, dy, view) {
  const rect = fitRect(start, view);
  if (mode === 'move') return fitRect({ ...rect, x: rect.x + dx, y: rect.y + dy }, view);
  return {
    ...rect,
    width: clamp(rect.width + dx, 280, view.width - rect.x),
    height: clamp(rect.height + dy, 200, view.height - rect.y),
  };
}
