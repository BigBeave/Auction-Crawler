Set WshShell = CreateObject("WScript.Shell")
WshShell.CurrentDirectory = "d:\Anti G Master Workspace folder\Auction-Crawler"
WshShell.Run """C:\Python314\pythonw.exe"" ""d:\Anti G Master Workspace folder\Auction-Crawler\auction_crawler.py""", 0, False
