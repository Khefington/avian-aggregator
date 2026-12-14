/** One line about a clicked bird: tag, species, fixes, and how far along its route it is. */
export function trackText(t: { tagId: string; species: string; fixes: number;
  progress: number | null }): string {
  const along = t.progress === null ? "" : ` · ${Math.round(t.progress * 100)}% along its route`;
  return `${t.tagId} · ${t.species} · ${t.fixes} fixes${along}`;
}
