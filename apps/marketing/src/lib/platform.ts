export type Platform = { os: "mac" | "win" | "linux" };

// Phones and tablets have no desktop download, so they get the generic download link.
export function detectPlatform(userAgent: string, maxTouchPoints: number): Platform | null {
  // Android user agents contain "Linux" and iOS user agents contain "Mac OS X".
  if (/Android|iPhone|iPad|iPod/i.test(userAgent)) return null;
  if (/Win/i.test(userAgent)) return { os: "win" };
  // iPadOS Safari sends a Mac user agent by default; only the touch screen
  // tells it apart from a Mac.
  if (/Mac/i.test(userAgent)) return maxTouchPoints > 1 ? null : { os: "mac" };
  if (/Linux/i.test(userAgent)) return { os: "linux" };
  return null;
}
