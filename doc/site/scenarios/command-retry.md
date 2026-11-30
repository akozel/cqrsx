---
aside: false
pageClass: wide
---

# A command with a conflict retry

Two nodes take commands for one concert. Each node has its own lock, so both load the same state;
the event store lets one write through. The other repeats the whole attempt on the fresh state.

<C4Scene view="commandRetry" height="max(640px, 78vh)">
  Click a component or a coloured message to read what it is.
</C4Scene>

Commands are amber, events green, the refused write red, the pause before the next attempt dotted; the
other arrows are calls and their answers.
