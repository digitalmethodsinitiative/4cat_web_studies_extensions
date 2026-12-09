"""
Selenium Webpage Screenshot Scraper

Currently designed around Firefox, but can also work with Chrome; results may vary
"""
import datetime
import ural
import time
import os
import re

from selenium.common import UnexpectedAlertPresentException

from extensions.web_studies.selenium_scraper import SeleniumSearch
from common.lib.exceptions import QueryParametersException, ProcessorInterruptedException
from common.lib.user_input import UserInput
from common.lib.helpers import UniqueFilenames, convert_to_int, url_to_hash


class ScreenshotWithSelenium(SeleniumSearch):
    """
    Get HTML via the Selenium webdriver and Firefox browser
    """
    type = "image-downloader-screenshots-search"  # job ID
    category = "Search"  # category
    title = "Screenshot Generator"  # title displayed in UI
    description = "Take screenshots of webpages"  # description displayed in UI
    extension = "zip"
    media_type = "image"

    eager_selenium = True

    @classmethod
    def get_options(cls, parent_dataset=None, config=None):
        options = {
            "intro-1": {
                "type": UserInput.OPTION_INFO,
                "help": "The given URLs are opened (remotely) in a Firefox browser and screenshots are then taken "
                        "according to the given parameters. The screenshots can then be downloaded as a .zip archive.\n\n"
                        "Please enter a list of urls, one per line. Invalid URLs will be ignored and duplicate URLs will "
                        "be skipped. URLs need to include a protocol, i.e. they need to start with `http://` or `https://`."
            },
            "query": {
                "type": UserInput.OPTION_TEXT_LARGE,
                "help": "List of URLs"
            },
            "capture": {
                "type": UserInput.OPTION_CHOICE,
                "help": "Capture region",
                "options": {
                    "viewport": "Capture only browser window (viewport)",
                    "all": "Capture entire page"
                },
                "default": "viewport"
            },
            "resolution": {
                "type": UserInput.OPTION_CHOICE,
                "help": "Window size",
                "tooltip": "Note that the browser interface is included in this resolution (as it would be in 'reality'). "
                           "Screenshots will be slightly smaller than the selected size as they do not include the "
                           "interface. Only effective when capturing the browser viewport.",
                "options": {
                    "1024x786": "1024x786",
                    "1280x720": "1280x720 (720p)",
                    "1920x1080": "1920x1080 (1080p)",
                    "1440x900": "1440x900",
                },
                "default": "1280x720"
            },
            "wait-time": {
                "type": UserInput.OPTION_TEXT,
                "help": "Load time",
                "tooltip": "Maximum seconds to wait and allow the page to finish loading. If the page finishes loading "
                           "earlier, the screenshot is taken immediately. Note: images may still take time to load after"
                           " the page itself has finished loading.",
                "default": 6,
                "min": 0,
                "max": 60,
            },
            "pause-time": {
                "type": UserInput.OPTION_TEXT,
                "help": "Pause time",
                "tooltip": "Before each screenshot, wait this many seconds before taking the screenshot. This can help "
                           "with images loading or if a site seems to be blocking the screenshot generator due to "
                           "repeat requests. Wayback Machine captures and other slow sites often require longer waits "
                           "(suggest 15 seconds).",
                "default": 0,
                "min": 0,
                "max": 30,
            },
            "advanced-options-toggle": {
                "type": UserInput.OPTION_CHOICE,
                "help": "Show advanced options",
                "options": {
                    "false": "No",
                    "true": "Yes"
                },
                "default": "false"
            },
            "intro-cookies": {
                "type": UserInput.OPTION_INFO,
                "help": "The following options can be used to add user cookies to the browser. This can be useful for sites that require a login or that show cookie "
                        "walls before allowing access to the site content. These options may not work for all sites and may lead to unexpected results, such as "
                        "missing screenshots or incomplete page loads. *This may also result in blocked access to some sites or even banning*. You can use tools such as "
                        "[Cookie-Editor](https://addons.mozilla.org/en-US/firefox/addon/cookie-editor/) to copy your brower's cookies.",
                "requires": "advanced-options-toggle==true"
            },
            "cookies-toggle": {
                "type": UserInput.OPTION_CHOICE,
                "help": "Upload cookies format",
                "options": {
                    "none": "Don't add user cookies",
                    "json": "Add user cookies in JSON format",
                    },
                "default": "none",
                "requires": "advanced-options-toggle==true"
            },
            "add_user_cookies_json": {
                "type": UserInput.OPTION_TEXT_JSON,
                "help": "Cookies in JSON format",
                "default": [],
                "tooltip": 'e.g. [{"name": "cookie1", "value": "value1", "domain": ".example.com"}, {"name": "cookie2", "value": "value2", "domain": ".example.com"}]',
                "requires": ["advanced-options-toggle==true", "cookies-toggle==json"],
                "sensitive": True,
            },
        }
        if config.get('selenium.firefox_extensions') and config.get('selenium.firefox_extensions', default={}).get('i_dont_care_about_cookies', {}).get('path'):
            options["ignore-cookies"] = {
               "type": UserInput.OPTION_TOGGLE,
               "help": "Attempt to ignore cookie walls",
               "default": False,
               "tooltip": 'If enabled, a Firefox extension will attempt to "agree" to any cookie walls automatically.'
            }

        if config.get("selenium.display_advanced_options", default=False):
            options["anti_detection"] = {
                "type": UserInput.OPTION_TOGGLE,
                "default": False,
                "help": "Attempt to avoid bot detection",
                "tooltip": "Applies best-effort measures to make the browser look less automated. "
                           "Effectiveness is not guaranteed and varies per site; which measures were "
                           "applied is recorded in the log.",
            }

        return options

    def get_items(self, query):
        """
        Separate and check urls, then loop through each and take screenshots.

        :param query:
        :return:
        """
        urls_to_scrape = query.get('query')
        ignore_cookies = self.parameters.get("ignore-cookies")
        capture = self.parameters.get("capture")
        resolution = self.parameters.get("resolution", "1024x786")
        pause = self.parameters.get("pause-time")
        wait = self.parameters.get("wait-time")

        # Cookies
        user_cookies = self.parameters.get("add_user_cookies_json", []) if self.parameters.get("cookies-toggle") == "json" else []
        
        width = convert_to_int(resolution.split("x")[0], 1024)
        height = convert_to_int(resolution.split("x").pop(), 786) if capture == "viewport" else None

        # Staging area
        results_path = self.dataset.get_staging_area()
        self.dataset.log('Staging directory location: %s' % results_path)

        # Enable Firefox extension: i don't care about cookies
        if ignore_cookies:
            self.enable_firefox_extension(self.config.get('selenium.firefox_extensions').get('i_dont_care_about_cookies', {}).get('path'))
            self.dataset.update_status("Enabled Firefox extension: i don't care about cookies")

        screenshots = 0
        done = 0
        # Do not scrape the same site twice
        scraped_urls = set()
        # Hands out the screenshot names, so a repeated URL cannot overwrite an earlier screenshot
        filenames = UniqueFilenames(results_path)
        total_urls = len(urls_to_scrape)
        # a list of URLs is collected here rather than another dataset's posts, so no dataset holds the posts
        # this media belongs to, and the entries record no post IDs
        metadata = self.dataset.new_media_metadata(from_dataset=None, processor_type=self.type)

        count = 0
        while urls_to_scrape:
            count += 1
            # Grab first url
            url = urls_to_scrape.pop(0)
            if url in scraped_urls:
                done += 1
                continue

            self.dataset.update_progress(done / total_urls)
            self.dataset.log("Capturing screenshot %i of %i: %s" % (done + 1, total_urls, url))

            filename = self.filename_from_url(url, filenames=filenames)
            result = {
                "id": url_to_hash(url),
                "url": url,
                "timestamp": None,
                "error": [],
                "final_url": None,
                "subject": None,
            }

            attempts = 0
            success = False
            while attempts < 2:
                if self.interrupted:
                    raise ProcessorInterruptedException("Interrupted while making screenshots")

                attempts += 1
                start_time = time.time()
                get_success, errors = self.get_with_error_handling(url, cookie_jar=user_cookies, max_attempts=1, wait=wait, restart_browser=True)
                if errors:
                    # Even if success, it is possible to have errors on earlier attempts
                    [result['error'].append("Attempt %i: %s" % (attempts + i, str(error))) for i, error in enumerate(errors)]
                if not get_success:
                    # Try again
                    self.dataset.log("Error collecting screenshot for %s: %s" % (url, ', '.join([str(error) for error in errors])))
                    continue

                if capture == "all":
                    # Scroll down to load all content until wait time exceeded
                    self.scroll_down_page_to_load(max_time=wait)

                if pause:
                    time.sleep(pause)

                page_loaded = self.check_page_is_loaded(max_time=max(int(wait-start_time), 1), auto_dismiss_alert=True)
                scraped_urls.add(url)

                try:
                    self.save_screenshot(results_path.joinpath(filename), width=width, height=height, viewport_only=(capture == "viewport"))
                except Exception as e:
                    self.dataset.log("Error saving screenshot for %s: %s" % (url, str(e)))
                    result['error'].append("Attempt %i: %s" % (attempts, str(e)))
                    continue
                self.dataset.log("Page load time with screenshot: %s" % (time.time() - start_time))

                # Update file attribute with url if supported
                if hasattr(os, "setxattr"):
                    os.setxattr(results_path.joinpath(filename), 'user.url', url.encode())

                screenshots += 1
                success = True
                break

            result['timestamp'] = int(datetime.datetime.now().timestamp())
            result['error'] = ', '.join(result['error'])
            if success:
                self.dataset.update_status("Processed %i/%i URL(s) with %i screenshot(s) taken" % (done + 1, total_urls, screenshots))
                # Update result
                result['final_url'] = self.driver.current_url
                result['subject'] = self.driver.title

            # Record result data. A screenshot that was taken is a file in the archive; one that failed is only
            # a record of the attempt, since no file was written for it
            if success:
                metadata.add_item(filename=filename, post_ids=[], url=url,
                                  extra={"id": result["id"], "timestamp": result["timestamp"],
                                         "final_url": result["final_url"], "subject": result["subject"],
                                         "error": result["error"]})
            else:
                metadata.add_failure(post_ids=[], reason="error", reason_description=result["error"], url=url,
                                     extra={"id": result["id"], "timestamp": result["timestamp"]})
            done += 1

        metadata.write(results_path)

        self.dataset.log('Screenshots taken: %i' % screenshots)
        if screenshots != done:
            self.dataset.log("%i URLs could not be screenshotted" % (done - screenshots)) # this can also happens if two provided urls are the same
        # finish up
        self.dataset.update_status("Compressing images")
        return results_path

    @staticmethod
    def validate_query(query, request, config):
        """
        Validate input for a dataset query on the Selenium Webpage Scraper.

        Will raise a QueryParametersException if invalid parameters are
        encountered. Parameters are additionally sanitised.

        :param dict query:  Query parameters, from client-side.
        :param request:  Flask request
        :param User user:  User object of user who has submitted the query
        :return dict:  Safe query parameters
        """

        preprocessed_urls = SeleniumSearch.urls_from_query(query)

        max_sites = config.get("selenium.max_sites", default=120)
        if len(preprocessed_urls) > max_sites:
            raise QueryParametersException(f"You cannot collect more than {max_sites} screenshots per dataset. If you have more URLs, consider limiting your dataset first by either decreasing the resolution (i.e. fewer screenshots per year) or the length of the dataset (i.e. covering a shorter period of time).")

        # wayback machine toolbar remover
        # temporary inclusion to make student life easier
        detoolbarred_urls = []
        for url in preprocessed_urls:
            if re.findall(r"archive\.org/web/[0-9]+/", url):
                url = re.sub(r"archive\.org/web/([0-9]+)/", "archive.org/web/\\1if_/", url)

            detoolbarred_urls.append(url)

        preprocessed_urls = detoolbarred_urls

        return {
            **query,
            "query": preprocessed_urls
        }

    @staticmethod
    def filename_from_url(url, filenames=None, extension=".png"):
        """
        Return a filename for a given url.

        A screenshot is of a page, not of a file the URL points at, so the name keeps the domain and the timestamp
        readable and hashes the rest of the URL.

        Pass a `UniqueFilenames` for the directory the screenshots are written to, and the name returned is
        reserved there so that nothing else is handed it. The same URL, or the same archived snapshot, can be
        asked for twice in one dataset (a URL list may repeat an entry, and the Archive.org toolbar rewrite can
        turn two entries into one), and without that the second screenshot overwrites the first without a word.

        :param str url:  URL
        :param UniqueFilenames filenames:  Names taken in the directory the screenshots are written to, which
        also records the name returned here. Files already in that directory count as taken, and so does a name
        handed out but not yet written, since a name is used in the metadata before its file exists. None returns
        a name without reserving it.
        :param str extension:  Extension to append, the dot included
        :return str:  Filename, extension included
        """
        url_hash = url_to_hash(url)
        domain = ural.get_domain_name(url)

        # Special cases
        timestamp = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
        if "web.archive.org/web/" in url:
            archived_url = url.split("web.archive.org/web/")[1]
            if "://" in archived_url:
                # Extract archived timestamp
                timestamp = archived_url.split("/")[0].replace("if_", "")
                # Extract archived domain
                domain = archived_url.split("://")[1].split("/")[0].strip("/") + "-archived"

        # Replace `:` before port in domain
        if ":" in domain:
            domain = domain.replace(":", "_")

        # the timestamp and hash are what identify the screenshot, so an over-long name gives up domain characters
        # rather than those; a few bytes are held back for the "-1" that UniqueFilenames adds on a collision
        suffix = f"-{timestamp}-{url_hash}{extension}"
        max_domain_bytes = 255 - len(suffix.encode("utf-8")) - 4
        while len(domain.encode("utf-8")) > max_domain_bytes:
            domain = domain[:-1]

        filename = domain + suffix
        return filenames.reserve(filename) if filenames is not None else filename
