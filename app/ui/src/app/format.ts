// Number and time formats in the browser's own language and style.
export const fmt = new Intl.NumberFormat();
export const fmt1 = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });
export const fmtRate = new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 });
export const clock = new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit",
  second: "2-digit" });
