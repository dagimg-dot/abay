// The docs' page order, shared by the sidebar (astro.config.mjs) and the llms.txt index, so both
// list the pages the same way.
export const repo = "https://github.com/dagimg-dot/abay";

export const sections = [
  {
    label: "Start here",
    items: ["start/introduction", "start/quick-start", "start/agents", "start/how-it-compares", "vs-river", "improvements", "start/status"],
  },
  {
    label: "Guides",
    items: [
      "guides/sending",
      "guides/workers",
      "guides/typed-queues",
      "guides/retries",
      "guides/queues-and-policies",
      "guides/redrive",
      "guides/manual-fetch",
      "guides/group-concurrency",
      "guides/scheduling",
      "guides/pubsub",
      "guides/update-and-upsert",
      "guides/flows",
      "guides/sql",
      "guides/testing",
    ],
  },
  {
    label: "Running in production",
    items: ["run/delivery-guarantees", "run/latency", "run/operations", "run/how-it-works"],
  },
  {
    label: "Reference",
    items: [
      "reference/api",
      "reference/configuration",
      "reference/errors",
      "reference/benchmark",
      "reference/development",
      "reference/credits",
    ],
  },
];
