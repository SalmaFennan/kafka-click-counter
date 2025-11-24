package ma.enset.clickproducer.controller;

import lombok.RequiredArgsConstructor;
import ma.enset.clickproducer.service.ClickProducerService;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;

@Controller
@RequiredArgsConstructor
public class ClickController {

    private final ClickProducerService clickProducerService;

    @GetMapping("/")
    public String index(Model model) {
        return "index";
    }

    @PostMapping("/click")
    @ResponseBody
    public String handleClick(@RequestParam(required = false) String userId) {
        clickProducerService.sendClick(userId);
        return "Click envoyé avec succès !";
    }
}