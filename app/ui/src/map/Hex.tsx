import { memo } from "react";
import { hexPath } from "./projection";

/**
 * One hexagon on the 2D map. It only redraws when its hexagon or color changes, so an update only
 * touches hexagons whose color step changed. Hexagons are never reordered (callers keep a fixed
 * order), so the browser just changes a color instead of rebuilding shapes.
 */
export const Hex = memo(function Hex({ cell, fill }: { cell: string; fill: string }) {
  return <path d={hexPath(cell)} fill={fill} className="hex" data-cell={cell} />;
});
