---
title: "Manual fetch and settle"
---

Without a worker loop, `Fetch` claims jobs and you settle them with `Complete`, `Fail`, `Cancel` or `DeleteJob` before their `ExpireIn` passes (and `Touch` them within their `Heartbeat`, if they have one).

```go
jobs, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{BatchSize: 10})
if err != nil {
	return err
}
for _, job := range jobs {
	// ...
}
res, err := abayClient.Complete(ctx, "exports", jobs, nil, abay.CompleteOptions{})
if errors.Is(err, abay.ErrNotSettled) {
	// Some jobs expired or were claimed again since this fetch; res.Settled lists the others.
}
```

**Attempt fencing.** A fetched `*Job` carries the attempt it was fetched at (`RetryCount`). `Complete`, `Fail`, `Cancel`, `Touch` and `DeleteJob` act only on that attempt. If the job expired, failed or was claimed again since, the call changes nothing for that job and returns an error wrapping `ErrNotSettled`, so inside your transaction you can roll back. The `ByID` variants (`CompleteByID`, `FailByID` and so on) act on whatever attempt is current and are not fenced. Fetching or settling inside your transaction works through `FetchOptions.DB` and the `DB` field of the settle options.
