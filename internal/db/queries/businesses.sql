-- name: GetBusinessByID :one
SELECT * FROM businesses WHERE id = $1;

-- name: ListBusinessesByOwnerPhone :one
SELECT * FROM businesses WHERE owner_phone = $1 LIMIT 1;

-- name: UpdateBusiness :one
UPDATE businesses
SET name = COALESCE(sqlc.narg('name'), name),
    currency = COALESCE(sqlc.narg('currency'), currency),
    category = CASE WHEN sqlc.arg('set_category')::boolean THEN sqlc.narg('category') ELSE category END,
    location = CASE WHEN sqlc.arg('set_location')::boolean THEN sqlc.narg('location') ELSE location END,
    email = CASE WHEN sqlc.arg('set_email')::boolean THEN sqlc.narg('email') ELSE email END,
    updated_at = CURRENT_TIMESTAMP
WHERE id = sqlc.arg('id')
RETURNING *;
