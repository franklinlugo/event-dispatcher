import { useEffect, useState } from "react";

// Two views do not need a router: the URL hash holds the route, so links, reloads, and the back
// button work. "#/events/<id>" is an event's detail; anything else is the event list.
export type Route = { name: "events" } | { name: "event"; id: string };

function parse(hash: string): Route {
  const match = /^#\/events\/([^/]+)$/.exec(hash);
  return match?.[1] ? { name: "event", id: decodeURIComponent(match[1]) } : { name: "events" };
}

export function eventHref(id: string): string {
  return `#/events/${encodeURIComponent(id)}`;
}

export function useHashRoute(): Route {
  const [route, setRoute] = useState(() => parse(window.location.hash));
  useEffect(() => {
    const update = () => setRoute(parse(window.location.hash));
    window.addEventListener("hashchange", update);
    return () => window.removeEventListener("hashchange", update);
  }, []);
  return route;
}
