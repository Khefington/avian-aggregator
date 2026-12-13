import { memo } from "react";
import { hexPath } from "./projection";

/**
 * One hexagon. Memoized on (cell, fill): when a diff arrives, only hexagons whose color step
 * changed touch the DOM. Elements are never reordered (callers keep a stable order), so the
 * browser updates a fill attribute instead of removing and re-inserting nodes.
 */
export const Hex = memo(function Hex({ cell, fill }: { cell: string; fill: string }) {
  return <path d={hexPath(cell)} fill={fill} className="hex" data-cell={cell} />;
});
