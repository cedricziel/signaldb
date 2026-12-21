// Attribute SVG clicks to the surrounding HTML control. The SDK records
// the raw target and exposes no retargeting hook, so userAction.test.ts
// guards this dependency on its private onClick method.

import { UserActionInstrumentation } from "@opentelemetry/browser-instrumentation/experimental/user-action";

type WithOnClick = { onClick(event: MouseEvent): void };

function closestHtmlElement(target: EventTarget | null): HTMLElement | null {
  let node: Element | null = target instanceof Element ? target : null;
  while (node !== null && !(node instanceof HTMLElement)) {
    node = node.parentElement;
  }
  return node;
}

/** Native getters like `pageX` must run against the real event, hence the
 * explicit receiver. */
function retargetEvent(
  event: MouseEvent,
  resolvedTarget: HTMLElement,
): MouseEvent {
  return new Proxy(event, {
    get(realEvent, prop, _receiver) {
      if (prop === "target") return resolvedTarget;
      return Reflect.get(realEvent, prop, realEvent);
    },
  });
}

export class SvgAwareUserActionInstrumentation extends UserActionInstrumentation {
  private clickListener: ((event: MouseEvent) => void) | undefined;

  protected override _onEnable(): void {
    if (this.clickListener) return;
    this.clickListener = (event: MouseEvent) => {
      const element = closestHtmlElement(event.target);
      if (!element) return;
      (this as unknown as WithOnClick).onClick(retargetEvent(event, element));
    };
    document.addEventListener("click", this.clickListener, true);
  }

  protected override _onDisable(): void {
    if (!this.clickListener) return;
    document.removeEventListener("click", this.clickListener, true);
    this.clickListener = undefined;
  }
}
