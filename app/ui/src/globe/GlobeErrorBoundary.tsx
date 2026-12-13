import { Component, type ReactNode } from "react";

/** Shows a message instead of a blank panel if the globe throws while starting or rendering. */
export class GlobeErrorBoundary extends Component<{ children: ReactNode }, { error: string | null }> {
  state = { error: null as string | null };
  static getDerivedStateFromError(e: unknown) {
    return { error: String((e as Error)?.message ?? e) };
  }
  render() {
    if (this.state.error) {
      return <div className="globe-message" role="alert"><p><strong>The globe failed to start.</strong></p>
        <p>{this.state.error}</p><p>The 2D map works everywhere.</p></div>;
    }
    return this.props.children;
  }
}
