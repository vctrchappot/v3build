# Keeping unattended agents moving

Two opt-in settings keep a long run going while you are away. Both are off by default and apply to every thread on the environment.

## Answer questions automatically

**Settings → Threads → Agent questions → Answer questions automatically**

When an agent asks a multiple-choice question and nobody answers within five minutes, V3 Build picks the option the agent marked as recommended (a label ending in "(Recommended)") and lets the run continue.

- **Only recommended options**: A question without a recommended option stays open until you answer it. So does a question where only some of the required parts have one.
- **You stay in control**: Answering yourself first cancels the automatic answer. Turn the setting off while a question waits and it is left alone.
- **After a restart**: Questions that kept waiting while the server was down are answered right after it starts, if they are already past five minutes.

## Switch models when usage runs out

**Settings → Threads → Usage limits → Switch model when usage runs out**, with the order set in **Settings → Threads → New threads → Fallback order**.

When a thread stops because its provider is out of usage, it continues on the first usable model after its current one in your fallback order. The new model receives the thread's history as in any [provider switch](./portable-handoffs.md).

- **One direction**: The order is only walked forward, so a thread never bounces back to a model that already ran out. When the list is used up, the thread stays limited and you can resume it yourself.
- **Usable means ready**: Models of providers that are disabled, signed out, not installed, or currently limited are skipped.
- **Waiting wins**: A thread you chose to resume at its limit's reset (**Resume at reset**, **Resume after usage limits**) keeps waiting and is not switched.
- **Not the single fallback model**: The **Fallback model** setting still only picks the model for new threads when the default model's provider is out of usage.
