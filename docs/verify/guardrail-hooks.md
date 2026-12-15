# Guardrail hooks (#188)

On gasserver, after a deploy with #188:

1. Add to the root `pack.cue` and `jobshop reload`:
   ```cue
   hooks: [{
       on: "action"
       actions: ["verify-hook"]
       handler: "verify.star:deny"
   }]
   ```
   Put the callback in `verify.star` beside that root pack:
   ```python
   def deny(event, args):
       return {"decision": "deny", "reason": "verify"}
   ```
2. `jobshop guard verify-hook; echo $?` from the admin socket prints
   `"decision": "deny"` and exits 1. `jobshop guard push` prints
   allow and exits 0 (the hook is limited to `verify-hook`).
3. `journalctl -u jobshop | grep 'hook decision'` shows the deny.
4. Remove the hook and reload.
