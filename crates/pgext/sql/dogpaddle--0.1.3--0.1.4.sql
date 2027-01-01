-- DogPaddle extension upgrade: 0.1.3 -> 0.1.4
-- Enables HOT updates on dogpaddle.views to lower metadata WAL amplification.

ALTER TABLE dogpaddle.views SET (fillfactor = 70);
