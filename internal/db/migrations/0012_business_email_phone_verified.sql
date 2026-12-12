-- Optional merchant email and phone verification timestamp recorded on signup.
ALTER TABLE businesses
    ADD COLUMN email TEXT,
    ADD COLUMN phone_verified_at TIMESTAMP(3);
