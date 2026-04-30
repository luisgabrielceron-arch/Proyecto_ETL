import pandas as pd

from include.etl.pipeline import transform_merge


def test_transform_merge_left_join_on_artist():
    spotify = pd.DataFrame(
        [
            {
                "track_name": "Flowers",
                "artist": "Miley Cyrus",
                "release_date": "2023-01-13",
                "popularity": 92,
                "danceability": 0.7,
                "energy": 0.6,
            }
        ]
    )
    grammys = pd.DataFrame(
        [
            {
                "award_year": 2023,
                "category": "Record of the Year",
                "nominee": "Flowers",
                "artist": "Miley Cyrus",
                "winner": True,
            }
        ]
    )
    merged = transform_merge(spotify_df=spotify, grammys_df=grammys)

    assert merged.loc[0, "artist"] == "Miley Cyrus"
    assert merged.loc[0, "category"] == "Record of the Year"
    assert bool(merged.loc[0, "winner"]) is True
