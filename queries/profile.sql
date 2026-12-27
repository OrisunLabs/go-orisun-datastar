-- name: ProfileUser :one
SELECT user_id,
       CAST(coalesce(name, '') AS TEXT)             AS name,
       CAST(coalesce(username, '') AS TEXT)         AS username,
       CAST(coalesce(email, '') AS TEXT)            AS email,
       CAST(coalesce(image, '') AS TEXT)            AS image,
       CAST(coalesce(bio, '') AS TEXT)              AS bio,
       CAST(coalesce(header_image_url, '') AS TEXT) AS header_image_url
FROM profile_stats
WHERE user_id = @user_id;


-- name: FindProcessedProfile :one
SELECT row_key
FROM profile_event_positions
WHERE commit_position = @commit_position
  AND prepare_position = @prepare_position;

-- name: LoadProfileProjection :one
SELECT user_id,
       name,
       username,
       email,
       bio,
       image,
       header_image_url,
       last_event_commit_position,
       last_event_prepare_position
FROM profile_stats
WHERE user_id = @user_id;

-- name: SaveProfileProjection :execrows
INSERT INTO profile_stats AS p(user_id, name, username, email, bio, image, header_image_url, last_event_commit_position,
                               last_event_prepare_position)
VALUES (@user_id, @name, @username, @email, @bio, @image, @header_image_url, @last_event_commit_position,
        @last_event_prepare_position)
ON CONFLICT(user_id) DO UPDATE SET name=EXCLUDED.name,
                                   username=EXCLUDED.username,
                                   email=EXCLUDED.email,
                                   bio=EXCLUDED.bio,
                                   image=EXCLUDED.image,
                                   header_image_url=EXCLUDED.header_image_url,
                                   last_event_commit_position=EXCLUDED.last_event_commit_position,
                                   last_event_prepare_position=EXCLUDED.last_event_prepare_position,
                                   updated_at=CURRENT_TIMESTAMP
WHERE (p.last_event_commit_position, p.last_event_prepare_position) <=
      (EXCLUDED.last_event_commit_position, EXCLUDED.last_event_prepare_position);

-- name: AddProfileEventPosition :exec
-- One row per applied occurrence; a repeated position is refused, never merged.
INSERT INTO profile_event_positions(row_key, commit_position, prepare_position, event_type)
VALUES (@row_key, @commit_position, @prepare_position, @event_type);

-- name: DeleteProfileByRegisteredID :exec
DELETE
FROM profile_stats
WHERE user_id = @user_registered_id;

-- name: ProfileProjectionReached :one
SELECT EXISTS (SELECT 1 FROM profile_stats
 WHERE user_id = @id AND (last_event_commit_position,last_event_prepare_position) >= (@commit_position,@prepare_position)) AS reached;
