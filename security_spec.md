# Security Specification — Firestore Rules

## 1. Data Invariants
1. Every document outside `/users/{userId}` is denied by default (`allow read, write: if false`).
2. Only a signed-in user with `email_verified == true` may read (`get`) or write their own `/users/{userId}` document (`request.auth.uid == userId`).
3. Collection listing (`allow list`) on `/users` is disabled to prevent user enumeration or scraping.
4. `ownerId`, `robloxUserId`, `profit`, and `createdAt` are immutable after creation; `createdAt` and `updatedAt` must equal `request.time`.
5. No shadow/ghost fields are allowed (`keys().hasAll(...) && keys().hasOnly(...)` on create, `affectedKeys().hasOnly(...)` on update).

## 2. The "Dirty Dozen" Adversarial Payloads
1. **Unauthenticated Read**: `GET /users/uid_1` with `auth == null` -> `PERMISSION_DENIED`.
2. **Cross-User Read**: `GET /users/uid_2` as `uid_1` -> `PERMISSION_DENIED`.
3. **Unverified Email Write**: `CREATE /users/uid_1` with `email_verified == false` -> `PERMISSION_DENIED`.
4. **Collection Scrape**: `LIST /users` as `uid_1` -> `PERMISSION_DENIED`.
5. **Identity Spoofing**: `CREATE /users/uid_1` with `ownerId: "uid_2"` -> `PERMISSION_DENIED`.
6. **Shadow/Ghost Field**: `CREATE /users/uid_1` with extra `isAdmin: true` -> `PERMISSION_DENIED`.
7. **ID Poisoning**: `CREATE /users/<200-char-invalid-id>` -> `PERMISSION_DENIED`.
8. **Profit Tampering**: `UPDATE /users/uid_1` changing `profit: 999999` -> `PERMISSION_DENIED`.
9. **Username Regex Violation**: `CREATE /users/uid_1` with `username: "a!b"` -> `PERMISSION_DENIED`.
10. **Avatar URL Poisoning**: `CREATE /users/uid_1` with `avatarUrl: "<1000-char string>"` -> `PERMISSION_DENIED`.
11. **Timestamp Forgery**: `CREATE /users/uid_1` with client `createdAt` != `request.time` -> `PERMISSION_DENIED`.
12. **Immutable Field Mutation**: `UPDATE /users/uid_1` changing `robloxUserId` or `createdAt` -> `PERMISSION_DENIED`.
