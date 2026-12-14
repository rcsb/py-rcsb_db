# File:    TimeUtilTests.py
# Author:  J. Westbrook
# Date:    9-Jul-2018
# Version: 0.001
#
# Update:
#
#
#
##
"""
Tests for Convenience utilities to manipulate time stamps.

"""

__docformat__ = "restructuredtext en"
__author__ = "John Westbrook"
__email__ = "jwest@rcsb.rutgers.edu"
__license__ = "Apache 2.0"

import datetime
import logging
import os
import time
import unittest
from unittest import mock

from rcsb.db.utils.TimeUtil import TimeUtil

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s]-%(module)s.%(funcName)s: %(message)s")
logger = logging.getLogger()
logger.setLevel(logging.INFO)

HERE = os.path.abspath(os.path.dirname(__file__))
TOPDIR = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))


class TimeUtilTests(unittest.TestCase):
    def setUp(self):
        self.__verbose = True
        #
        self.__startTime = time.time()
        logger.debug("Starting %s at %s", self.id(), time.strftime("%Y %m %d %H:%M:%S", time.localtime()))

    def tearDown(self):
        endTime = time.time()
        logger.debug("Completed %s at %s (%.4f seconds)", self.id(), time.strftime("%Y %m %d %H:%M:%S", time.localtime()), endTime - self.__startTime)

    def testTimeStamps(self):
        """Verify time stamp operations."""
        try:
            tU = TimeUtil()
            tS = tU.getTimestamp(useUtc=True)
            logger.debug("TS (UTC) = %s(%d)", tS, len(tS))
            self.assertTrue(len(tS) >= 32)
            #
            tS = tU.getTimestamp(useUtc=False)
            logger.debug("TS = %s(%d)", tS, len(tS))
            self.assertTrue(len(tS) >= 32)

            # self.assertTrue(ok)
            wS1 = tU.getCurrentWeekSignature()
            logger.debug("Current week signature %s", wS1)
            td = datetime.date.today()

            wS2 = tU.getWeekSignature(td.year, td.month, td.day)
            logger.debug("Computed week signature %s", wS2)
            self.assertEqual(wS1, wS2)
            #
            tS = tU.getTimestamp(useUtc=True)
            logger.debug("TS (UTC) = %s(%d)", tS, len(tS))
            self.assertTrue(len(tS) >= 32)
            dt = tU.getDateTimeObj(tS)
            logger.debug("Recycled DT (UTC) %s", dt.isoformat(" "))
            #
            tS = tU.getTimestamp(useUtc=False)
            logger.debug("TS (local) = %s(%d)", tS, len(tS))
            self.assertTrue(len(tS) >= 32)
            #
            dt = tU.getDateTimeObj(tS)
            logger.debug("Recycled DT (local) %s", dt.isoformat(" "))

        except Exception as e:
            logger.exception("Failing with %s", str(e))
            self.fail()

    def testWeekSignatureIsoYear(self):
        """Verify that week signatures pair the ISO 8601 week number with its ISO year at year boundaries."""
        tU = TimeUtil()
        for (yyyy, mm, dd), expected in [
            ((42, 6, 15), "0042_24"),
            ((2018, 5, 23), "2018_21"),
            ((2024, 12, 29), "2024_52"),
            ((2024, 12, 30), "2025_01"),
            ((2024, 12, 31), "2025_01"),
            ((2025, 1, 1), "2025_01"),
            ((2022, 1, 1), "2021_52"),
            ((2022, 1, 3), "2022_01"),
            ((2020, 12, 31), "2020_53"),
            ((2021, 1, 1), "2020_53"),
            ((2021, 1, 4), "2021_01"),
            ((2026, 12, 31), "2026_53"),
            ((2027, 1, 1), "2026_53"),
            ((2027, 1, 3), "2026_53"),
            ((2027, 1, 4), "2027_01"),
        ]:
            with self.subTest(date=f"{yyyy:04d}-{mm:02d}-{dd:02d}"):
                self.assertEqual(tU.getWeekSignature(yyyy, mm, dd), expected)

        for mockedDate, expected in [
            ((2024, 12, 30), "2025_01"),
            ((2027, 1, 3), "2026_53"),
        ]:
            with self.subTest(today=mockedDate), mock.patch("rcsb.db.utils.TimeUtil.datetime", wraps=datetime) as mockDatetime:
                mockDatetime.date.today.return_value = datetime.date(*mockedDate)
                self.assertEqual(tU.getCurrentWeekSignature(), expected)


def timeStampSuite():
    suiteSelect = unittest.TestSuite()
    suiteSelect.addTest(TimeUtilTests("testTimeStamps"))
    suiteSelect.addTest(TimeUtilTests("testWeekSignatureIsoYear"))
    return suiteSelect


if __name__ == "__main__":
    #
    mySuite = timeStampSuite()
    unittest.TextTestRunner(verbosity=2).run(mySuite)
